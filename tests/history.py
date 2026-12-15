import json,subprocess,collections,hashlib
def get(ref,path):
 s=subprocess.check_output(['git','show',ref+':'+path]).decode()
 return json.loads(s.split('=',1)[1].strip(';\n') if path.endswith('.js') else s)
base=get('acb8562','fires_data.json')
print('seed hashes',len(base['seen_keys']))
pts={};dates=collections.Counter()
refs=subprocess.check_output(['git','log','--reverse','--format=%H','acb8562..714d58b','--','recent_fires.js']).decode().splitlines()
for rev in refs:
 r=get(rev,'recent_fires.js')
 for p in r['points']:
  pts[(p['date'],p['time'],p['lat'],p['lon'],p['src'])]=p
print(len(refs),len(pts),min(pts),max(pts))
print(collections.Counter(p['date'] for p in pts.values()).most_common(3))
print(collections.Counter(p['date'] for p in pts.values() if p['date']<='2026-03-30'))
print(len([p for p in pts.values() if p['date']>'2026-03-29']))
print(collections.Counter(p['src'] for p in pts.values()))
from gis import locations
print('historical snapshots',locations(pts.values()))
