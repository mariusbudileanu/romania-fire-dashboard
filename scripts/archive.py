"""Build a new, offline research copy. Never update dashboard totals here."""
import csv
import gzip
import hashlib
import json
import math
import statistics
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from pyproj import Transformer
from shapely import Point
from update_data import spatial_index


def build(dest, files, gpkg=None):
    dest.mkdir(exist_ok=False)
    geometry = gpkg or Path('uat.geojson')
    if gpkg:
        from boundaries import source
        from shapely import STRtree, prepare
        polygons, codes, _ = source(gpkg, 'natcode')
        prepare(polygons)
        tree = STRtree(polygons)
        props = [{'siruta':code} for code in codes]
        local = Transformer.from_crs(4326,3844,always_xy=True).transform
    else:
        tree, props = spatial_index()
    transform = Transformer.from_crs(4326,3035,always_xy=True).transform
    observations, qa, cells, power = {}, Counter(), defaultdict(set), defaultdict(list)
    manifest = {}
    counts = Counter()
    products = {'N':'SNPP','N20':'NOAA20','N21':'NOAA21','Terra':'MODIS','Aqua':'MODIS'}
    with gzip.open(dest/'observations.csv.gz','wt',newline='') as out:
        writer=csv.writer(out)
        writer.writerow(['file','row','utc','platform','lat','lon','frp_mw','qa','siruta','east_5km','north_5km'])
        for path in files:
            if path.name in manifest:
                raise ValueError('File names must be distinct')
            entry = manifest[path.name] = dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest(),rows=0)
            with path.open(encoding='utf-8-sig',newline='') as src:
                for line,r in enumerate(csv.DictReader(src),2):
                    entry['rows']+=1
                    time = datetime.strptime(r['ACQ_DATE'].replace('/','-')+' '+r['ACQ_TIME'].zfill(4),'%Y-%m-%d %H%M')
                    sat = r['SATELLITE']
                    y,x,frp = map(float,(r['LATITUDE'],r['LONGITUDE'],r['FRP']))
                    if not (43<y<49 and 20<x<30 and math.isfinite(frp) and frp>=0):
                        raise ValueError((path.name,line))
                    code = products[sat]
                    year = time.year
                    date = time.date().isoformat()
                    entry['first']=min(entry.get('first',date),date)
                    entry['last']=max(entry.get('last',date),date)
                    counts[year,code]+=1
                    key=(time,sat,y,x)
                    location=''
                    a,b=(math.floor(v/5000) for v in transform(x,y))
                    if key in observations:
                        state='duplicate' if observations[key]==frp else 'revision'
                    else:
                        observations[key]=frp
                        pt=Point(*local(x,y)) if gpkg else Point(x,y)
                        hits=tree.query(pt,predicate='intersects')
                        if len(hits)!=1:
                            state='overlap' if len(hits) else 'outside_uat'
                        elif not tree.geometries[hits[0]].contains(pt):
                            state='boundary'
                        else:
                            state='assigned'
                            location=props[hits[0]]['siruta']
                            cells[a,b,sat].add(year)
                            power[a,b,sat].append(frp)
                    qa[state]+=1
                    writer.writerow([path.name,line,time.isoformat()+'Z',sat,y,x,frp,state,location,a,b])
    with (dest/'grid.csv').open('w',newline='') as out:
        writer=csv.writer(out)
        writer.writerow(['west_m_3035','south_m_3035','platform','n','years_positive','median_mw','p95_mw','p99_mw'])
        for (a,b,sat),values in sorted(power.items()):
            v=sorted(values)
            writer.writerow([5000*a,5000*b,sat,len(v),len(cells[a,b,sat]),statistics.median(v),
                             v[math.ceil(.95*len(v))-1],v[math.ceil(.99*len(v))-1]])
    published=json.loads(Path('fires_data.json').read_text())['by_year_src']
    with (dest/'comparison.csv').open('w',newline='') as out:
        writer=csv.writer(out)
        writer.writerow(['year','product','input_rows','published','difference'])
        for r in published:
            for src in sorted(set(products.values())):
                n=counts[r['YEAR'],src]
                writer.writerow([r['YEAR'],src,n,r[src],n-r[src]])
    report=dict(inputs=manifest,qa=qa,geometry=hashlib.sha256(geometry.read_bytes()).hexdigest())
    (dest/'manifest.json').write_text(json.dumps(report,indent=2))
    print(report)


if __name__=='__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('dest',type=Path)
    parser.add_argument('files',type=Path,nargs='+')
    parser.add_argument('--gpkg',type=Path)
    args = parser.parse_args()
    build(args.dest,args.files,args.gpkg)
