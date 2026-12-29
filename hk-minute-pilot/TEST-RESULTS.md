# Test receipt — 2026-12-29

- Local synthetic tests: 3 passed (replay idempotency, conflicting duplicate rejection, malformed or wrong-date bar rejection).
- Dot cloud machine: AKShare 1.20.98 did not return valid JSON for HK minute data.
- Prefect Cloud: isolated deployment created; one manual probe for 00100.HK / 2026-12-28 successfully cloned the repository and installed dependencies, then failed at the Eastmoney source request with `Push2RateLimitError` after a remote connection close. No bars were returned or persisted. The upstream reason is interpreted by AKShare as possible temporary IP rate limiting; not independently verified.
- Do not retry repeatedly or enable recurring collection on this source. No production schedule was enabled. Coverage, auction treatment, daily reconciliation, units and durable storage remain unverified.
