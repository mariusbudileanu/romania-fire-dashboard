"""GIS rules from the December 2026 FireAtlas baseline."""
import hashlib
from pathlib import Path

from datetime import datetime
import shapely as g
import numpy as np
from pyproj import Transformer
from pyogrio.raw import read

def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def polygons(gpkg):
    meta,_,wkb,values=read(gpkg)
    assert meta['crs']=='EPSG:3844'
    cols=dict(zip(meta['fields'],values))
    shapes=g.from_wkb(wkb)
    assert len(shapes)==len(set(cols['natcode']))==3186 and g.is_valid(shapes).all() and g.coverage_is_valid(shapes)
    g.prepare(shapes)
    return g.STRtree(shapes),cols
def classify(rows,tree,cols):
    x=np.array([float(i[3]) for i in rows])
    y=np.array([float(i[2]) for i in rows])
    assert ((x>20)&(x<30)&(y>43)&(y<49)).all()
    points=g.points(*Transformer.from_crs(4326,3844,always_xy=True).transform(x,y))
    east,north=Transformer.from_crs(4326,3035,always_xy=True).transform(x,y)
    ids,polys=tree.query(points)
    ok=g.intersects(tree.geometries[polys],points[ids])
    ids,polys=ids[ok],polys[ok]
    count=np.bincount(ids,minlength=len(rows))
    contain=g.contains(tree.geometries[polys],points[ids])
    location={i:j for i,j,c in zip(ids,polys,contain) if c and count[i]==1}
    for i,r in enumerate(rows):
        if i in location:
            j=location[i]
            qa='assigned'
            code,county=cols['natcode'][j],cols['countyMn'][j]
        else:
            qa=['outside_uat','boundary','overlap'][min(count[i],2)]
            code=county=''
        yield r+[qa,code,county,int(east[i]//5000)*5000,int(north[i]//5000)*5000]
fields='utc platform lat lon frp_mw dn confidence version type file row qa siruta county west_m_3035 south_m_3035'.split()
products={'N':'SNPP','N20':'NOAA20','N21':'NOAA21','Terra':'MODIS','Aqua':'MODIS'}
def norm(d,t,sat,lat,lon,frp,dn,conf,v,kind,f,i):
    a=datetime.strptime(d.replace('/','-')+' '+t.zfill(4),'%Y-%m-%d %H%M')
    assert sat in products and dn in ['D','N'] and 0<=float(frp)<1e7
    return [a.isoformat()+'Z',sat,lat,lon,frp,dn,conf,v,kind,f,i]
