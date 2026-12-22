import sys
import tempfile
from contextlib import redirect_stdout
import io
import unittest
from pathlib import Path
from datetime import date
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from firms_store import Archive, parse, encode, windows, availability, PRODUCTS

P='VIIRS_NOAA21'
M='2026-10'
D=date(2026,10,31)
L=date(2026,11,1)
T=date(2026,11,2)
DATA=('latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,frp,daynight\n'
      '45,24,301,0.5,0.4,2026-10-31,15,N21,VIIRS,n,2.0NRT,5,N\n')
def nrt():
    return parse(DATA,P,'NRT',D,D)
def sp(*args):
    return parse(DATA.replace('2.0NRT','2'),P,'SP',D,D)

class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store=Archive(tmp.name,init=True)
        self.store.ingest(P,nrt(),D,D)
        self.meta=self.store.state[P]['months'][M]

    def test_overlap_revision_and_empty(self):
        for rows in [nrt(),{},parse(DATA.replace(',5,N',',6,N'),P,'NRT',D,D)]:
            self.store.ingest(P,rows,D,D)
        self.assertEqual(self.meta['NRT']['rows'],1)
        self.assertEqual(next(iter(self.store.read(P,M,'NRT').values()))['frp'],'6')

    def test_promotion(self):
        for limit,now in [(D,D),(date(2026,10,30),L),(D,L),(D,L)]:
            self.store.promote(P,M,limit,now,sp)
            self.assertEqual(self.meta['active'],'NRT')
        self.store.promote(P,M,D,T,sp)
        self.assertEqual(self.meta['active'],'SP')
        self.store.ingest(P,nrt(),D,D)
        self.assertEqual(self.meta['active'],'SP')
        self.assertEqual(self.store.read(P,M,'NRT'),nrt())
        self.store.save()

    def test_empty_changed_and_error(self):
        self.store.promote(P,M,D,L,sp)
        with redirect_stdout(io.StringIO()):
            self.store.promote(P,M,D,T,lambda *a:{})
        self.assertNotIn('pending',self.meta)
        self.store.promote(P,M,D,T,sp)
        def fail(*args):
            raise RuntimeError()
        with self.assertRaises(RuntimeError):
            self.store.sync(P,T,fail)
        self.assertEqual(self.store.state[P]['through'],str(D))
        self.assertEqual(self.meta['active'],'NRT')

    def test_validation(self):
        for a,b in [('N21','N20'),('45,','49,'),('2.0NRT','2'),('301','nan'),('10-31','10-30'),(',5,N',',inf,N')]:
            with self.assertRaises(ValueError):
                parse(DATA.replace(a,b),P,'NRT',D,D)
        with self.assertRaises(ValueError):
            parse(DATA+DATA.splitlines()[1].replace(',5,N',',9,N'),P,'NRT',D,D)

    def test_integrity(self):
        (self.store.root/self.meta['NRT']['file']).write_text('broken')
        with self.assertRaises(ValueError):
            self.store.save()

    def test_gap_and_metadata(self):
        self.assertEqual([n for _,n in windows(date(2026,12,23),date(2027,1,2))],[5,5,1])
        header='data_id,min_date,max_date\n'
        with self.assertRaises(ValueError):
            availability(header)
        limits=availability(header+''.join(p+'_SP,2000-01-01,2026-10-31\n' for p in PRODUCTS))
        self.assertEqual(limits[P],D)

if __name__=='__main__':
    unittest.main()
