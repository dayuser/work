"""Synthetic reliability exercise. No external APIs or Notion data."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

from prefect import flow, task, get_run_logger

SOURCE = "https://example.com/research/one"
PAYLOAD = {"title": "Synthetic item", "source": SOURCE, "type": "技术"}
REQUIRED = {"title", "source", "type"}


class VerificationError(RuntimeError):
    pass


class LostWriteResponse(RuntimeError):
    pass


def canonical_url(url: str) -> str:
    p = urlsplit(url)
    if p.scheme not in {"http", "https"} or not p.netloc:
        raise ValueError("Expected an HTTP source URL")
    # Fixture has no meaningful query params; for real providers use their
    # documented canonical URI, not blanket query removal.
    return urlunsplit((p.scheme.lower(), p.netloc.lower(), p.path, p.query, ""))


def key_for(row: dict) -> str:
    return hashlib.sha256(canonical_url(row["source"]).encode()).hexdigest()


@contextmanager
def open_store(path: str):
    con = sqlite3.connect(path, timeout=5)
    try:
        with con:
            con.execute("CREATE TABLE IF NOT EXISTS inbox (event_key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
            yield con
    finally:
        con.close()


def row_count(path: str) -> int:
    if not Path(path).is_file():
        return 0
    with open_store(path) as con:
        return con.execute("SELECT COUNT(*) FROM inbox").fetchone()[0]


@task(cache_policy=None)
def load_config(missing: bool) -> dict:
    if missing:
        raise ValueError("Config missing; collection and write forbidden")
    return {"enabled_sources": ["synthetic"], "max_items": 1}


@task(cache_policy=None)
def collect(config: dict) -> list[dict]:
    if config["enabled_sources"] != ["synthetic"]:
        raise ValueError("Unexpected source config")
    return [dict(PAYLOAD)]


@task(cache_policy=None)
def validate(rows: list[dict], config: dict) -> list[dict]:
    if len(rows) > config["max_items"]:
        raise ValueError("Capacity exceeded")
    for row in rows:
        if not REQUIRED <= row.keys() or any(not row[k] for k in REQUIRED):
            raise ValueError("Required fields missing")
        key_for(row)
    return rows


@task(retries=1, retry_delay_seconds=0, cache_policy=None)
def write(path: str, row: dict, lose_ack: bool) -> str:
    """An atomic mock sink; a lost acknowledgment is raised AFTER commit."""
    logger = get_run_logger()
    key = key_for(row)
    wire = json.dumps(row, sort_keys=True, ensure_ascii=False)
    with open_store(path) as con:
        # SQLite atomically serializes inserts with the primary key.
        cur = con.execute("INSERT OR IGNORE INTO inbox VALUES (?, ?)", (key, wire))
        created = cur.rowcount == 1
        stored = con.execute("SELECT payload FROM inbox WHERE event_key=?", (key,)).fetchone()
        if not stored or stored[0] != wire:
            raise VerificationError("Existing key has conflicting payload; no overwrite")
    if created and lose_ack:
        logger.warning("Injected fault: write committed, acknowledgement lost")
        raise LostWriteResponse("Write result lost after commit")
    result = "created" if created else "recovered_existing"
    logger.info("Write result: %s", result)
    return result


@task(cache_policy=None)
def readback(path: str, row: dict, unavailable: bool) -> None:
    if unavailable:
        raise VerificationError("Readback unavailable; success prohibited")
    with open_store(path) as con:
        result = con.execute("SELECT payload FROM inbox WHERE event_key=?", (key_for(row),)).fetchone()
    if result is None or json.loads(result[0]) != row:
        raise VerificationError("Readback mismatch")
    get_run_logger().info("Verified persisted row by stable key")


@flow(name="life-os-synthetic-workflow", log_prints=True)
def workflow(path: str, missing_config: bool = False, readback_unavailable: bool = False, lose_ack: bool = False) -> dict:
    config = load_config(missing_config)
    rows = validate(collect(config), config)
    outcomes = []
    for row in rows:
        result = write(path, row, lose_ack)
        readback(path, row, readback_unavailable)
        outcomes.append(result)
    # Success is emitted only after every row has passed readback.
    return {"status": "verified", "verified_count": len(outcomes), "outcomes": outcomes}


def check(condition: bool, label: str):
    if not condition:
        raise AssertionError(label)
    print(f"PASS | {label}")


@flow(name="life-os-acceptance", log_prints=True)
def run_acceptance() -> dict:
    """A green acceptance flow requires expected FAILED subflows, not fake successes."""
    with tempfile.TemporaryDirectory(prefix="lifeos-synthetic-") as tmp:
        config_path = str(Path(tmp) / "missing.db")
        state = workflow(config_path, missing_config=True, return_state=True)
        check(state.is_failed() and row_count(config_path) == 0, "missing config -> Failed, zero writes")

        verify_path = str(Path(tmp) / "unverified.db")
        state = workflow(verify_path, readback_unavailable=True, return_state=True)
        check(state.is_failed() and row_count(verify_path) == 1, "readback unavailable -> Failed, committed row retained")
        state = workflow(verify_path, return_state=True)
        check(state.is_completed() and row_count(verify_path) == 1, "readback recovery -> verified, no duplicate")

        retry_path = str(Path(tmp) / "retry.db")
        state = workflow(retry_path, lose_ack=True, return_state=True)
        check(state.is_completed() and state.result()["outcomes"] == ["recovered_existing"] and row_count(retry_path) == 1,
              "lost write response -> automatic task retry recovers one row")
        state = workflow(retry_path, return_state=True)
        check(state.is_completed() and row_count(retry_path) == 1, "entire flow replay -> still exactly one row")
    return {"status": "passed", "checks": 5, "production_data_changed": False}


if __name__ == "__main__":
    run_acceptance()
