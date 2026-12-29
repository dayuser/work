"""One-minute HK stocks ETL pilot (local SQLite; no trades or credentials)."""
from __future__ import annotations
import argparse, json, sqlite3
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo

HK = ZoneInfo('Asia/Hong_Kong')
SCHEMA = '''CREATE TABLE IF NOT EXISTS minute_bar (
 symbol TEXT NOT NULL, bar_time TEXT NOT NULL, source TEXT NOT NULL, adjustment TEXT NOT NULL,
 open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL,
 volume_raw TEXT NOT NULL, turnover_raw TEXT NOT NULL, acquired_at TEXT NOT NULL,
 PRIMARY KEY(symbol, bar_time, source, adjustment))'''

def stock_code(raw):
    code = raw.upper().removesuffix('.HK')
    if not code.isascii() or not code.isdecimal() or len(code)>5 or int(code)==0:
        raise ValueError('expected 1-5 digit HK stock code')
    return code.zfill(5)

def numeric(value, label, *, positive=False):
    try: d=Decimal(str(value))
    except (InvalidOperation, ValueError): raise ValueError(f'invalid {label}: {value!r}') from None
    if not d.is_finite() or (d<=0 if positive else d<0):
        raise ValueError(f'invalid {label}: {value!r}')
    return d

def normalize(raw_rows, symbol, target_date, source):
    result={}; acquired=datetime.now(HK).isoformat()
    for row in raw_rows:
        dt=datetime.fromisoformat(str(row['time']))
        dt=dt.replace(tzinfo=HK) if dt.tzinfo is None else dt.astimezone(HK)
        if dt.date()!=target_date: continue
        if dt.second or dt.microsecond: raise ValueError('not minute aligned')
        stamp=dt.isoformat()
        o,h,l,c=(numeric(row[k],k,positive=True) for k in ('open','high','low','close'))
        if l>min(o,c) or h<max(o,c) or l>h: raise ValueError(f'invalid OHLC: {stamp}')
        v=numeric(row['volume'],'volume'); a=numeric(row['turnover'],'turnover')
        item=(stock_code(symbol),stamp,source,'none',str(o),str(h),str(l),str(c),str(v),str(a),acquired)
        if stamp in result and result[stamp][4:10]!=item[4:10]: raise ValueError(f'conflicting duplicate {stamp}')
        result[stamp]=item
    if not result: raise ValueError('no bars for target trading date')
    return [result[k] for k in sorted(result)]

def upsert(path, bars):
    if not bars: raise ValueError('no records to persist')
    with sqlite3.connect(path) as conn:
        conn.execute(SCHEMA)
        conn.executemany('''INSERT INTO minute_bar VALUES (?,?,?,?,?,?,?,?,?,?,?)
          ON CONFLICT(symbol,bar_time,source,adjustment) DO UPDATE SET
           open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
           volume_raw=excluded.volume_raw,turnover_raw=excluded.turnover_raw,acquired_at=excluded.acquired_at''',bars)
        for bar in bars:
            observed=conn.execute('SELECT * FROM minute_bar WHERE symbol=? AND bar_time=? AND source=? AND adjustment=?',bar[:4]).fetchone()
            if observed!=bar: raise RuntimeError('readback mismatch')
    return len(bars)

def pull_akshare(symbol, target_date):
    import akshare as ak
    day=target_date.isoformat()
    df=ak.stock_hk_hist_min_em(symbol=stock_code(symbol),period='1',adjust='',start_date=f'{day} 00:00:00',end_date=f'{day} 23:59:59')
    return df.rename(columns={'时间':'time','开盘':'open','最高':'high','最低':'low','收盘':'close','成交量':'volume','成交额':'turnover'}).to_dict('records')

def main():
    p=argparse.ArgumentParser(); p.add_argument('--symbol',default='00100'); p.add_argument('--date',required=True,type=date.fromisoformat); p.add_argument('--db',type=Path,default=Path('bars.sqlite3')); args=p.parse_args()
    now=datetime.now(HK)
    if args.date>now.date() or (args.date==now.date() and now.time()<time(17)):
        raise SystemExit('refusing potentially incomplete session; use prior completed trading date or run after 17:00 HKT')
    bars=normalize(pull_akshare(args.symbol,args.date),args.symbol,args.date,'akshare_eastmoney')
    print(json.dumps({'status':'readback_ok','symbol':stock_code(args.symbol),'date':args.date.isoformat(),'bars':upsert(args.db,bars),'first':bars[0][1],'last':bars[-1][1],'coverage':'unverified','volume_unit':'provider raw'},ensure_ascii=False))

if __name__=='__main__': main()
