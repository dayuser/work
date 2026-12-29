"""Prefect one-shot source connectivity probe; no production writes or schedule."""
from datetime import date, datetime, timedelta
from pathlib import Path
import sys
from prefect import flow, get_run_logger
sys.path.insert(0, str(Path(__file__).resolve().parent))
from collector import HK, normalize, pull_akshare

@flow(name='hk-minute-source-probe', log_prints=True, timeout_seconds=120)
def probe(symbol: str = '00100', trade_date: str = '2026-12-28'):
    d=date.fromisoformat(trade_date)
    # Probe recent, completed date only; no orders, no persistence in this flow.
    if d >= datetime.now(HK).date():
        raise ValueError('probe requires prior completed date')
    raw=pull_akshare(symbol,d)
    bars=normalize(raw,symbol,d,'akshare_eastmoney')
    timestamps={datetime.fromisoformat(b[1]) for b in bars}
    # A full normal continuous trading day has 330 one-minute intervals.
    # This probe targets 2026-12-28 only; exchange holidays or half-days need calendar.
    if d!=date(2026,12,28):
        raise ValueError('probe calendar currently verified for 2026-12-28 only')
    possibilities=[]
    for offset in (0,1):
        expected=set()
        for hour,minute,count in ((9,30,150),(13,0,180)):
            t=datetime(d.year,d.month,d.day,hour,minute,tzinfo=HK)+timedelta(minutes=offset)
            expected.update(t+timedelta(minutes=i) for i in range(count))
        possibilities.append((len(expected-timestamps),offset))
    missing,offset=min(possibilities)
    logger=get_run_logger()
    logger.info('Source response: symbol=%s date=%s rows=%d first=%s last=%s continuous_missing=%d inferred_timestamp_offset=%d (0=start,1=end)',symbol,trade_date,len(bars),bars[0][1],bars[-1][1],missing,offset)
    if missing:
        raise ValueError('continuous session incomplete; no archival success')
    logger.info('Complete continuous-session timestamp coverage; volume units and daily reconciliation still require verification; no production writes')
    return {'count':len(bars),'first':bars[0][1],'last':bars[-1][1],'coverage':'continuous_session_only','persisted':False}

if __name__=='__main__': probe()
