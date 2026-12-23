"""Replacement and attribution tests for the active monthly publication path."""
from datetime import date
from pathlib import Path
import tempfile
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from firms_store import Archive, PRODUCTS, parse
from publish_archive import active, add, empty, location, point

class Publication(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store=Archive(tmp.name,init=True)
        for p in PRODUCTS:
            self.store.ingest(p,{},date(2026,1,1),date(2026,1,31))
        self.product='VIIRS_NOAA21'

    def insert(self,kind,power):
        version='2' if kind=='SP' else '2.0NRT'
        data=('latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,frp,daynight\n'
              f'45,24,301,0.5,0.4,2026-01-31,15,N21,VIIRS,n,{version},{power},N\n')
        rows=parse(data,self.product,kind,date(2026,1,1),date(2026,1,31))
        self.store.write(self.product,'2026-01',kind,rows)

    def test_corrected_power_replaces_preliminary(self):
        self.insert('NRT',8)
        self.insert('SP',6)
        self.insert('NRT',7)
        self.assertEqual([(r['frp'],kind) for _,r,kind in active(self.store)],[('6','SP')])
        self.store.state[self.product]['months']['2026-01']['active']='NRT'
        with self.assertRaises(ValueError):
            list(active(self.store))

    def test_gap_is_not_zero(self):
        self.store.state[self.product]['through']='2026-02-01'
        with self.assertRaises(ValueError):
            list(active(self.store))

    def test_season_and_frp_thresholds(self):
        units=[dict(cc=str(i),cn='County',siruta=str(i),name='Unit') for i in range(42)]
        d,j,u=empty(units)
        pts=[point('2024-02-29','0015','N21',45,24,2,'N','n','0',300,'2',unit) for unit in units]
        pts.append(point('2024-02-11','1400','Aqua',45,24,500,'D','80','0',300,'61',units[0]))
        add(d,j,u,pts)
        self.assertEqual([r['count'] for r in j['season']['nat_doy'][3:6]],[0,1,42])
        self.assertEqual(d['frp_hist'][1]['count'],42)
        self.assertEqual(d['frp_hist'][-1]['count'],1)
        self.assertEqual(d['conf_dist'][-1]['count'],1)
        self.assertEqual(d['frp_year'][0]['frp_sum'],584)
        self.assertEqual(location(45.0,24.0),'45.0,24.0')

if __name__=='__main__':
    unittest.main()
