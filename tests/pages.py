"""Check public release bytes and synchronized data. Uses no private API."""
from urllib.request import urlopen
from pathlib import Path
import hashlib, time

base='https://mariusbudileanu.github.io/romania-fire-dashboard/'
files=['index.html','dashboard.js','geography.js','fires_data.js','judete_timeseries.js',
       'uat.geojson','uat_stats.json','recent_fires.js']+[str(p) for p in Path('vendor').glob('*') if p.suffix in ('.js','.css')]
for attempt in range(10):
    stale=[]
    for path in files:
        expected=hashlib.sha256(Path(path).read_bytes()).hexdigest()
        with urlopen(base+path+'?release='+expected[:16],timeout=30) as r:
            if hashlib.sha256(r.read()).hexdigest()!=expected:
                stale.append(path)
    if not stale:
        print('Public release matches',len(files),'SHA-256 digests')
        break
    print('Waiting for Pages',stale)
    time.sleep(20)
else:
    raise RuntimeError('Deployment differs from checkout')
