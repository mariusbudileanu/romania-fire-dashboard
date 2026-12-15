"""Generate reproducible approximate area denominators for the two local boundary files."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
from pyproj import Transformer
from shapely.geometry import shape
from shapely import transform

ROOT = Path(__file__).resolve().parents[1]
LAYERS = {'choro': ('judete_exact.geojson', 'code'), 'uat': ('uat.geojson', 'siruta')}


def generate():
    project = Transformer.from_crs('EPSG:4326', 'EPSG:3035', always_xy=True).transform
    metadata = {
        'input': 'WGS84 lon,lat',
        'projection': 'ETRS89 / LAEA Europe (EPSG:3035)',
        'units': 'km²',
        'precision': '6 decimals for reproducibility, not survey accuracy',
        'scope': 'Generalized local polygons. Administrative areas are additive, not dissolved. Overlaps remain.',
        'sha256': {},
    }
    output = {'metadata': metadata}
    for key, (filename, prop) in LAYERS.items():
        data = (ROOT / filename).read_bytes()
        metadata['sha256'][filename] = hashlib.sha256(data).hexdigest()
        result = {}
        for feature in json.loads(data)['features']:
            code = str(feature['properties'][prop])
            if not code or code in result:
                raise ValueError(f'Invalid or repeated identifier in {filename}: {code}')
            poly = shape(feature['geometry'])
            if poly.geom_type not in ('Polygon', 'MultiPolygon') or not poly.is_valid or poly.is_empty:
                raise ValueError(f'Invalid geometry for {code}')
            projected = transform(poly, lambda coords: np.column_stack(project(*coords.T)))
            if not (projected.is_valid and 0 < projected.area < 1e11):
                raise ValueError(f'Invalid projected area for {code}')
            result[code] = round(projected.area / 1e6, 6)
        output[key] = result
    return json.dumps(output, sort_keys=True, ensure_ascii=False, separators=(',', ':')) + '\n'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='Verify stored areas without writing.')
    args = parser.parse_args()
    resource = ROOT / 'areas.json'
    new = generate()
    if args.check:
        if resource.read_text(encoding='utf-8') != new:
            raise SystemExit('Boundaries or denominators changed. Review before rebuilding areas.json.')
        print('EPSG:3035 denominators verified')
    else:
        resource.write_text(new, encoding='utf-8')
