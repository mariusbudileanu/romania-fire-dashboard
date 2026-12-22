"""Offline publication of shared boundaries, preserving source files and web IDs."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
from pyogrio.raw import read
from pyproj import Transformer
import shapely as g

ROOT = Path(__file__).resolve().parents[1]


def dump(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':'))


def validate(polygons):
    if (not g.is_valid(polygons).all() or g.is_empty(polygons).any()
            or not g.coverage_is_valid(polygons)):
        raise ValueError('Invalid polygon or shared boundary')


def source(path, field):
    meta, _, wkb, columns = read(path)
    if meta['crs'] != 'EPSG:3844':
        raise ValueError('Expected Stereo 70')
    attrs = dict(zip(meta['fields'],columns))
    keys = list(map(str,attrs[field]))
    p = g.from_wkb(wkb)
    if len(set(keys)) != len(p):
        raise ValueError('Repeated code')
    validate(p)
    return p, keys, attrs


def encode(path, key, shapes):
    data = json.loads(path.read_text())
    codes = [str(f['properties'][key]) for f in data['features']]
    if len(codes) != len(shapes) or set(codes) != shapes.keys():
        raise ValueError('Identifier mismatch')
    for feature, code in zip(data['features'],codes):
        shape = shapes[code]
        if shape.geom_type == 'Polygon':
            shape = g.MultiPolygon([shape])
        feature['geometry'] = g.geometry.mapping(shape)
    result = dump(data)
    validate(g.from_geojson([dump(f['geometry']) for f in json.loads(result)['features']]))
    return result


def build(uat, counties):
    u, ids, props = source(uat,'natcode')
    c, keys, _ = source(counties,'mnemonic')
    up, cp = ROOT/'uat.geojson', ROOT/'judete_exact.geojson'
    names = {r['properties']['siruta']:r['properties']['cc'] for r in json.loads(up.read_text())['features']}
    if names != dict(zip(ids,props['countyMn'])) or set(names.values()) != set(keys):
        raise ValueError('County crosswalk changed')
    group = lambda p: np.array([g.coverage_union_all(p[props['countyMn']==k]) for k in keys])
    if g.area(g.symmetric_difference(group(u),c)).sum() > 10:
        raise ValueError('Review source county differences above 10 square metres')
    project = Transformer.from_crs(3844,4326,always_xy=True).transform
    web = g.transform(g.coverage_simplify(u,80),project,interleaved=False)
    web = g.transform(web,lambda coords:np.round(coords,6))
    validate(web)
    units = encode(up,'siruta',dict(zip(ids,web)))
    regions = encode(cp,'code',dict(zip(keys,group(web))))
    script = ROOT/'geography.js'
    old = 'const JGJ = '+cp.read_text()+';'
    js = script.read_text()
    if not js.startswith(old):
        raise ValueError('County script out of sync')
    equal_area = Transformer.from_crs(3844,3035,always_xy=True).transform
    reference = {}
    for layer, polygons, codes in [('uat',u,ids),('choro',c,keys)]:
        areas = g.area(g.transform(polygons,equal_area,interleaved=False))/1e6
        reference[layer] = {k:round(float(v),6) for k,v in zip(codes,areas)}
    reference['source_sha256'] = [hashlib.sha256(path.read_bytes()).hexdigest() for path in (uat,counties)]
    up.write_text(units)
    cp.write_text(regions)
    script.write_text('const JGJ = '+regions+';'+js[len(old):])
    (ROOT/'scripts/source_areas.json').write_text(dump(reference)+'\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('uat',type=Path)
    parser.add_argument('counties',type=Path)
    args = parser.parse_args()
    build(args.uat,args.counties)
