import os
import sys
import json
import shutil
import unittest
import tempfile
from pathlib import Path
from datetime import datetime,timezone
from shapely.geometry import box
from shapely import STRtree

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
import update_data as api


class TestUpdate(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir,Path.cwd())
        os.chdir(tmp.name)
        for f in (*api.FILES,'uat.geojson','judete_exact.geojson'):
            shutil.copy(ROOT/f,f)
        self.now=datetime.fromisoformat(Path('recent_fires.js').read_text().split('"generated":"')[1][:19]).replace(tzinfo=timezone.utc)

    def csv(self,src):
        bt='brightness' if src=='MODIS_NRT' else 'bright_ti4'
        sat=dict(MODIS='Terra',SNPP='N',NOAA20='N20',NOAA21='N21')[api.SOURCES[src]]
        return (f'latitude,longitude,frp,acq_date,acq_time,daynight,satellite,version,confidence,{bt}\n'
                f'45.9544,22.867,4.24,{self.now.date()},0000,N,{sat},2.0NRT,65,320\n')

    def test_repeat(self):
        total=lambda:json.loads(Path('fires_data.json').read_text())['kpis']['total']
        n=total()
        api.update(self.now,self.csv)
        self.assertEqual(total(),n+4)
        api.update(self.now,self.csv)
        self.assertEqual(total(),n+4)

    def test_fail_closed(self):
        previous=[Path(f).read_bytes() for f in api.FILES]
        with self.assertRaises(ValueError):
            api.update(self.now,lambda s:'' if s=='MODIS_NRT' else self.csv(s))
        self.assertEqual(previous,[Path(f).read_bytes() for f in api.FILES])
        data=self.csv('MODIS_NRT')
        for bad in (data.splitlines()[0],data.replace('4.24','nan'),data.replace('4.24','-1'),
                    data.replace('0000','2570'),data.replace('45.9544','-91'),data[:-5],
                    data.replace(str(self.now.date()),'2025-02-29')):
            with self.assertRaises(ValueError):
                api.parse_csv(bad,'MODIS',self.now)
        leap=datetime(2024,2,29,12,tzinfo=timezone.utc)
        self.assertEqual(len(api.parse_csv(data.replace(str(self.now.date()),'2024-02-29'),'MODIS',leap)),1)

    def test_edges(self):
        index=(STRtree([box(0,0,1,1),box(1,0,2,1)]),['a','b'])
        for x,expected in [(0.5,'a'),(1,None),(2.01,None)]:
            self.assertEqual(api.locate(index,dict(lon=x,lat=0.5)),expected)

    def test_interruption_and_no_secret(self):
        from datetime import timedelta
        from unittest.mock import patch
        with self.assertRaises(ValueError):
            api.update(self.now+timedelta(days=5),self.csv)
        with patch.dict(os.environ,{'FIRMS_API_KEY':'example-only'}):
            with patch('urllib.request.urlopen',side_effect=Exception('example-only')):
                with self.assertRaises(RuntimeError) as err:
                    api.fetch('MODIS_NRT')
                self.assertNotIn('example-only',str(err.exception))

    def test_ambiguous(self):
        idx=(STRtree([box(0,0,1.1,1),box(1,0,2,1)]),['a','b'])
        self.assertIsNone(api.locate(idx,dict(lat=.5,lon=1.05)))

    def test_partial_and_late(self):
        def partial(product):
            body=self.csv(product)
            return body.splitlines()[0]+'\n' if product=='VIIRS_SNPP_NRT' else body
        total=lambda:json.loads(Path('fires_data.json').read_text())['kpis']['total']
        n=total()
        api.update(self.now,partial)
        self.assertEqual(total(),n+3)
        latest=json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
        self.assertEqual(latest['feed_rows'],dict(SNPP=0,NOAA20=1,NOAA21=1,MODIS=1))
        api.update(self.now,self.csv)
        self.assertEqual(total(),n+4)
        api.update(self.now,partial)
        self.assertEqual(total(),n+4)

    def test_no_publication(self):
        before=[Path(f).read_bytes() for f in api.FILES]
        for mode in ('empty','broken','offline'):
            calls=[]
            def download(product):
                calls.append(product)
                if mode=='empty':
                    return self.csv(product).splitlines()[0]
                if product=='VIIRS_SNPP_NRT':
                    if mode=='offline':
                        raise RuntimeError('unavailable')
                    return ''
                return self.csv(product)
            with self.assertRaises(ValueError):
                api.update(self.now,download)
            self.assertEqual(calls,list(api.SOURCES))
            self.assertEqual(before,[Path(f).read_bytes() for f in api.FILES])

    def test_window(self):
        from datetime import timedelta
        def batch(age):
            data=self.csv('MODIS_NRT').replace(str(self.now.date()),str(self.now.date()-timedelta(days=age)))
            return api.parse_csv(data,'MODIS',self.now,allow_empty=True)
        self.assertEqual(len(batch(4)),1)
        self.assertEqual(batch(5),[])
        with self.assertRaises(ValueError):
            batch(6)

    def test_legacy_overlap(self):
        old=dict(lat=45.9544,lon=22.867,date='2026-12-15',time='0132',
                 src='NOAA21',sat='N21',frp=1.8,dn='N')
        fresh=dict(old,lon=22.86703,frp=1.84)
        index={api.key(old):old}
        self.assertTrue(api.legacy_match(fresh,index))
        for change in (dict(time='0133'),dict(frp=2.1),dict(sat='N20'),dict(dn='D')):
            self.assertFalse(api.legacy_match(dict(fresh,**change),index))
        old['siruta']='91330'
        self.assertFalse(api.legacy_match(fresh,index))
