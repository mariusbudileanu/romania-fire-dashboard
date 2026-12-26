"""Calendar and ETRS89-LAEA cells. One row per UTC day, local shift, cell, county, platform, source type and illumination."""
from collections import Counter
import csv
from datetime import date, datetime, timezone
from functools import lru_cache
import gzip
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo
from pyproj import Transformer

LOCAL = ZoneInfo('Europe/Bucharest')
TO_GRID = Transformer.from_crs(4326,3035,always_xy=True)
TO_MAP = Transformer.from_crs(3035,4326,always_xy=True)
PRODUCTS = ['MODIS','SNPP','NOAA20','NOAA21']
PLATFORMS = ['Terra','Aqua','N','N20','N21']
EPOCH = date(2000,1,1)
BASE = Path('data/daily.json.gz')
STEP = 5000

@lru_cache(maxsize=100000)
def day_key(day, clock):
    t = datetime.fromisoformat(day+'T'+clock[:2]+':'+clock[2:]+'+00:00')
    offset = (t.astimezone(LOCAL).date()-t.date()).days
    assert offset in (0,1)
    return 2*(t.date()-EPOCH).days+offset

def cell(lon,lat):
    x,y = TO_GRID.transform(float(lon),float(lat),errcheck=True)
    return int(x//STEP)*1000+int(y//STEP)

def pack(points,codes):
    counts=Counter()
    for p in points:
        zone=cell(p['lon'],p['lat'])
        tag=codes.index(p['jud'])*4+PRODUCTS.index(p['src'])
        kind=['','0','1','2','3'].index(p['type'] or '')
        code=10*PLATFORMS.index(p['sat'])+5*['D','N'].index(p['dn'])+kind
        counts[day_key(p['date'],p['time']),zone,tag,code]+=1
    return [[*k[:3],n,k[3]] for k,n in sorted(counts.items())]

def seed(source):
    codes=sorted(r['JUDET_CODE'] for r in json.loads(Path('fires_data.json').read_text())['by_judet'])
    def history():
        with gzip.open(source,'rt') as f:
            for r in csv.DictReader(f):
                t=r['utc']
                if t[:4]>='2026':
                    continue
                assert r['qa']=='assigned' and r['stream']=='SP'
                assert cell(r['lon'],r['lat'])==int(r['west_m_3035'])//STEP*1000+int(r['south_m_3035'])//STEP
                yield dict(date=t[:10],time=t[11:16].replace(':',''),lon=r['lon'],lat=r['lat'],
                           jud=r['county'],src=r['product'],sat=r['platform'],dn=r['dn'],type=r['type'])
    rows=pack(history(),codes)
    assert sum(r[3] for r in rows)==433893
    BASE.write_bytes(gzip.compress(json.dumps([codes,rows],separators=(',',':')).encode(),mtime=0))

def publish(points,d,stamp):
    codes,rows=json.loads(gzip.decompress(BASE.read_bytes()))
    rows.extend(pack(points,codes))
    cells={r[1] for r in rows}
    nodes={}
    for v in sorted(cells):
        for k in (v,v+1,v+1000,v+1001):
            if k not in nodes:
                lon,lat=TO_MAP.transform(k//1000*STEP,k%1000*STEP,errcheck=True)
                nodes[k]=[round(lat,7),round(lon,7)]
    assert sum(r[3] for r in rows)==d['kpis']['total']
    data=dict(utc=stamp,local=datetime.fromisoformat(stamp.replace('Z','+00:00')).astimezone(LOCAL).isoformat(),
              platforms=PLATFORMS,counties=codes,products=PRODUCTS,total=d['kpis']['total'],nodes=nodes,rows=rows)
    Path('daily.json').write_text(json.dumps(data,separators=(',',':'),allow_nan=False))
    print(len(cells),'cells',len(rows),'groups')

if __name__=='__main__':
    seed(sys.argv[1])
