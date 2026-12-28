"""Verify deployed bytes and public surface against the release checkout."""
import hashlib
from pathlib import Path
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen

BASE = 'https://mariusbudileanu.github.io/romania-fire-dashboard/'
RUNTIME = set('''index.html navigation.mjs navigation.css land.html land.mjs corine2018.json events.html events.mjs events.bin calendar.html calendar.mjs research.mjs persistence.mjs calendar.css daily.json sentinel.html sentinel.mjs dashboard.js atlas.css stats.css flame.svg
analysis.mjs map.mjs exports.mjs icons.mjs stats.mjs geography.js
fires_data.js judete_timeseries.js recent_fires.js uat.topo.json vendor/topojson-client.min.js uat_stats.json areas.json
basemap/context.geojson basemap/relief.webp
vendor/leaflet.js vendor/leaflet-heat.js vendor/leaflet.css vendor/chart.umd.min.js
vendor/inter-latin-ext-wght-normal.woff2 vendor/inter-latin-wght-normal.woff2'''.split())
RUNTIME.update(str(p) for p in Path('vendor').glob('*LICENSE.txt'))


def tracked(ref):
    names = subprocess.check_output(['git', 'ls-tree', '-r', '--name-only', ref], text=True)
    return set(names.splitlines())


def excluded():
    current = tracked('HEAD')
    assets = {p for p in current if p.startswith(('vendor/', 'basemap/'))}
    assert assets <= RUNTIME, 'Unexpected file in static resources'
    assert RUNTIME <= current, 'Missing release resource'
    paths = (tracked('scientific-v1.0.0') | current) - RUNTIME
    return paths | {p[:-3] + '.html' for p in paths if p.endswith('.md')}


def matches(path, expected):
    try:
        with urlopen(BASE + quote(path), timeout=30) as response:
            if expected is None:
                return False
            if path.endswith(('.mjs', '.js')) and 'javascript' not in response.headers.get_content_type():
                return False
            return hashlib.sha256(response.read()).digest() == expected
    except HTTPError as exc:
        return expected is None and exc.code == 404
    except URLError:
        return False


if __name__ == '__main__':
    deny = excluded()
    pending = {p: hashlib.sha256(Path(p).read_bytes()).digest() for p in RUNTIME}
    pending.update(dict.fromkeys(deny))
    for attempt in range(10):
        pending = {p: digest for p, digest in pending.items() if not matches(p, digest)}
        if not pending:
            print('Public release matches', len(RUNTIME), 'SHA-256 digests and', len(deny), 'HTTP 404 checks')
            break
        print('Waiting for Pages. Outstanding resources:', len(pending), sorted(RUNTIME.intersection(pending)))
        time.sleep(20)
    else:
        raise RuntimeError('Deployment differs from release manifest')
