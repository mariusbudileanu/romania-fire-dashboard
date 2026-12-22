"""Check the actual decoded geometry, not only file sizes and feature counts."""
import json
from pathlib import Path
import sys
import numpy as np
import shapely as g


def load(path):
    features=json.loads(Path(path).read_text())['features']
    shapes=np.array([g.geometry.shape(f['geometry']) for f in features])
    assert g.is_valid(shapes).all() and not g.is_empty(shapes).any()
    assert g.coverage_is_valid(shapes)
    return shapes,[f['properties'] for f in features]


units,props=load('uat.geojson')
counties,regions=load('judete_exact.geojson')
assert len(units)==3186 and len(counties)==42
codes=np.array([p['cc'] for p in props])
for county,region in zip(counties,regions):
    assert county.equals(g.coverage_union_all(units[codes==region['code']]))
if len(sys.argv)>1:
    decoded,attributes=load(sys.argv[1])
    assert props==attributes
    assert g.equals_exact(g.normalize(units),g.normalize(decoded),0).all()
print('Administrative geometry and shared borders verified')
