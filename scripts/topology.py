"""Offline diagnostic only. Optional GeoPackage layers are reprojected in memory."""
import argparse
import json
from pathlib import Path
import shapely as g
from pyproj import Transformer


def project(polygons, source):
    return g.transform(polygons, Transformer.from_crs(source,3035,always_xy=True).transform,
                       interleaved=False)


def layer(path, code, package=None, name=None):
    if package:
        from pyogrio.raw import read
        meta, _, wkb, values = read(package, layer=name, columns=[code])
        ids = values[0]
        polygons = project(g.from_wkb(wkb), meta['crs'])
    else:
        features = json.loads(Path(path).read_text())['features']
        ids = [f['properties'][code] for f in features]
        polygons = project([g.geometry.shape(f['geometry']) for f in features],4326)
    if (not len(ids) or len(set(ids)) != len(ids) or any(x is None or not str(x).strip() for x in ids)
            or not g.is_valid(polygons).all() or g.is_empty(polygons).any()
            or not set(g.get_type_id(polygons)) <= {3,6}):
        raise ValueError(f'Check geometry or identifiers in {name or path}')
    left,right = g.STRtree(polygons).query(polygons,predicate='intersects')
    use = left < right
    pairs = g.intersection(polygons[left[use]],polygons[right[use]])
    overlaps = pairs[g.area(pairs)>0]
    union = g.union_all(polygons)
    print(name or path,len(ids),'pairs',len(overlaps),'unique overlap km²',
          round(g.union_all(overlaps).area/1e6,4),'union km²',round(union.area/1e6,4))
    return union


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--gpkg')
    parser.add_argument('--uat',default='uat')
    parser.add_argument('--county',default='judete')
    parser.add_argument('--uat-id',default='siruta')
    parser.add_argument('--county-id',default='code')
    a = parser.parse_args()
    u = layer('uat.geojson',a.uat_id,a.gpkg,a.uat)
    c = layer('judete_exact.geojson',a.county_id,a.gpkg,a.county)
    print('county minus UAT km²',round((c-u).area/1e6,4),'UAT minus county km²',round((u-c).area/1e6,4))
