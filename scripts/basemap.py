"""Generate cartographic context only. Data and terms in METHODOLOGY.md."""
from argparse import ArgumentParser
import hashlib
import json
from pathlib import Path
import tempfile
from urllib.request import urlopen
import shutil

import numpy as np
from PIL import Image
from shapely import box, clip_by_rect, set_precision
from shapely.geometry import mapping, shape

OUT = Path(__file__).resolve().parents[1] / 'basemap'
WEST, SOUTH, EAST, NORTH = 12, 38, 38, 53
EXTENT = box(WEST, SOUTH, EAST, NORTH)
BASE = 'https://raw.githubusercontent.com/nvkelso/natural-earth-'
RASTER = BASE + 'raster/f04832c819e7a203d159dffe93cd9245332d6b33/10m_rasters/SR_HR/SR_HR.tif'
VECTOR = BASE + 'vector/ca96624a56bd078437bca8184e78163e5039ad19/geojson/ne_10m_'
SHA256 = {
    'SR_HR.tif': '18d7e9171f860abd1108a5ac064946d15ad9b5b68d0644e97194e47ee4e93f5a',
    'admin_0_boundary_lines_land.geojson': '74d9c16229c095fde65943a9919e337682f044bcebccb120764f38edf3b70f4a',
    'lakes.geojson': '2d036f53dedec578001c5c30c2959ee7d4eebc1306900fa4367c49929ec8f2d9',
    'lakes_europe.geojson': 'b4dd9e7a5edd0d07b54768b5404d1ebe77f80b9d579c85fff65f90cf50369769',
    'ocean.geojson': 'f9696a1337c746a0f6c8c13bc60d0f230d2ef8d105198d5657726c8f8e763fc2',
    'rivers_lake_centerlines.geojson': 'bb854a900ecbd3b408df46d5e16e3e0f974ba55993f9d8b5c26e855273c0905a',
    'rivers_europe.geojson': '90712202ac46985812e90840df9acd5101599a9c649868d5bc55ee96c2fedd4c',
}


def source(cache, name):
    path = cache / name
    if not path.exists():
        url = RASTER if name.endswith('.tif') else VECTOR + name
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            download = Path(tmp) / name
            with urlopen(url, timeout=120) as response, download.open('wb') as out:
                shutil.copyfileobj(response, out)
            verify(download)
            download.replace(path)
    else:
        verify(path)
    return path


def verify(path):
    with path.open('rb') as f:
        digest = hashlib.file_digest(f, 'sha256').hexdigest()
    if digest != SHA256[path.name]:
        raise ValueError(f'Unexpected SHA-256 for {path.name}')


def relief(cache):
    # The verified, single-channel global source has 233,280,000 pixels.
    path = source(cache, 'SR_HR.tif')
    Image.MAX_IMAGE_PIXELS = 21600 * 10800
    with Image.open(path) as src:
        assert src.mode == 'L' and src.size == (21600, 10800)
        crop = src.crop(((WEST+180)*60, (90-NORTH)*60, (EAST+180)*60, (90-SOUTH)*60))
    data = np.asarray(crop, dtype=float)
    # Spherical Mercator is linear in longitude. Only the rows need resampling.
    bottom, top = np.arcsinh(np.tan(np.deg2rad([SOUTH, NORTH])))
    height = round(np.rad2deg(top-bottom) * 60)
    y = top - (np.arange(height)+0.5) * (top-bottom) / height
    lat = np.rad2deg(np.arctan(np.sinh(y)))
    assert np.all(np.diff(lat) < 0) and SOUTH < lat[-1] < lat[0] < NORTH
    rows = np.clip((NORTH-lat)*60 - 0.5, 0, len(data)-1)
    lo = rows.astype(int)
    hi = np.minimum(lo+1, len(data)-1)
    values = data[lo] + (data[hi]-data[lo]) * (rows-lo)[:, None]
    # Lift the gray of the plains and limit the contrast for thematic overlays.
    gray = np.interp(values, [0, 130, 206, 250, 255], [95, 175, 235, 254, 255])
    Image.fromarray(gray.round().astype('uint8')).save(
        OUT / 'relief.webp', quality=94, method=6, exact=True)


def context(cache):
    features = []
    layers = [('ocean','sea'), ('lakes','lake'), ('lakes_europe','lake'),
              ('admin_0_boundary_lines_land','border'),
              ('rivers_lake_centerlines','river'), ('rivers_europe','river')]
    for dataset, kind in layers:
        data = json.loads(source(cache, dataset+'.geojson').read_bytes())
        for feature in data['features']:
            attrs = feature['properties']
            style = kind
            if kind == 'river':
                if attrs['featurecla'] != 'River':
                    continue
                # Main course and delta branches in the global dataset.
                if dataset == 'rivers_lake_centerlines' and attrs['rivernum'] in (25,48,49,50,52):
                    style = 'danube'
            g = clip_by_rect(shape(feature['geometry']), *EXTENT.bounds)
            if g.is_empty:
                continue
            if not g.is_valid:
                raise ValueError(f'Invalid geometry after clipping {dataset}')
            g = set_precision(g.simplify(0.004, preserve_topology=True), 0.0001)
            if not g.is_empty:
                assert g.is_valid and EXTENT.covers(g)
                features.append({'type':'Feature', 'properties':{'kind':style}, 'geometry':mapping(g)})
    assert {f['properties']['kind'] for f in features} == {'sea','lake','border','danube','river'}
    collection = {'type':'FeatureCollection', 'features':features}
    (OUT / 'context.geojson').write_text(json.dumps(collection, separators=(',',':'), allow_nan=False))


if __name__ == '__main__':
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('cache', type=Path, help='Directory for source files, outside the repository')
    cache = parser.parse_args().cache
    cache.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(exist_ok=True)
    relief(cache)
    context(cache)
