import sqlite3,tempfile,unittest
from datetime import date
from pathlib import Path
from collector import normalize, upsert

class TestCollector(unittest.TestCase):
    def row(self, **kw):
        return dict({'time':'2026-12-28 09:31:00','open':'259.8','high':'260','low':'259','close':'259.2','volume':'100','turnover':'25980'},**kw)
    def test_replay(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=Path(tmp)/'bars.db'; rows=[self.row(), self.row(time='2026-12-28 09:32:00')]
            b=normalize(rows,'100.HK',date(2026,12,28),'fixture'); self.assertEqual(upsert(db,b),2); self.assertEqual(upsert(db,b),2)
            with sqlite3.connect(db) as c: self.assertEqual(c.execute('select count(*) from minute_bar').fetchone()[0],2)
    def test_conflict(self):
        with self.assertRaises(ValueError): normalize([self.row(),self.row(close='259.5')],'00100',date(2026,12,28),'fixture')
    def test_invalid(self):
        for row in [self.row(high='258'),self.row(volume='NaN'),self.row(time='2026-12-29 09:31:00')]:
            with self.assertRaises(ValueError): normalize([row],'00100',date(2026,12,28),'fixture')

if __name__=='__main__': unittest.main()
