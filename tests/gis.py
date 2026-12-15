"""Recompute GIS diagnostics and quantify ambiguous historical assignments."""
import json
from pathlib import Path
from collections import Counter
import subprocess
from shapely import STRtree, total_bounds
from shapely.geometry import shape, Point
from shapely.ops import transform
from pyproj import Transformer

project = Transformer.from_crs(4326,3035,always_xy=True).transform
for path,prop in [('judete_exact.geojson','code'),('uat.geojson','siruta')]:
    features=json.loads(Path(path).read_text())['features']
    props=[f['properties'] for f in features]
    polys=[shape(f['geometry']) for f in features]
    assert len(set(p[prop] for p in props))==len(features)
    assert all(p.is_valid and not p.is_empty and p.geom_type in ('Polygon','MultiPolygon') for p in polys)
    a,b,c,d=total_bounds(polys)
    assert 20<a<c<30 and 43<b<d<49
    tree=STRtree(polys)
    overlaps=[]
    for i,p in enumerate(polys):
        for j in tree.query(p,predicate='intersects'):
            if j<=i:continue
            area=transform(project,p.intersection(polys[j])).area
            if area>0:overlaps.append(area)
    print(path,Counter(p.geom_type for p in polys),'multipart',sum(len(p.geoms)>1 for p in polys if p.geom_type=='MultiPolygon'),
          'bounds',total_bounds(polys),'area sum km²',round(sum(transform(project,p).area for p in polys)/1e6,3),
          'overlaps',len(overlaps),'sum km²',round(sum(overlaps)/1e6,5),'max m²',round(max(overlaps,default=0),1))
    if prop=='code':
        assert Path('geography.js').read_text().startswith('const JGJ = '+Path(path).read_text()+';')
support={r['UAT_SIRUTA']:r for r in json.loads(Path('uat_stats.json').read_text())['by_uat']}
print('UAT without row',len(polys)-len(support),'name differences',sum(p['siruta'] in support and support[p['siruta']]['UAT_NAME']!=p['name'] for p in props))

def locations(pts):
    result=Counter()
    for p in pts:
        idx=tree.query(Point(p['lon'],p['lat']),predicate='within')
        result['outside' if not len(idx) else 'ambiguous' if len(idx)>1 else
               'county mismatch' if props[idx[0]]['cc']!=p['jud'] else
               'name mismatch' if p.get('uat') and props[idx[0]]['name']!=p['uat'] else 'match']+=1
    return result

recent=json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
print('recent',locations(recent['points']))
top=json.loads(Path('fires_data.json').read_text())['top_frp']
print('top',locations([dict(lat=p['LATITUDE'],lon=p['LONGITUDE'],jud=p['JUDET_NAME']) for p in top]))
