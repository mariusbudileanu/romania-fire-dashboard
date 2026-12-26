"""Reconcile the UTC calendar with the independent dashboard tables."""
import json
from pathlib import Path
from collections import Counter
from datetime import date,timedelta

a=json.loads(Path('daily.json').read_text())
d=json.loads(Path('fires_data.json').read_text())
last=-1
county,product,month=Counter(),Counter(),Counter()
days=set()
cells=set()
assert a['utc'][:10]==d['kpis']['last_update']
sat,kind=Counter(),Counter()
for t,z,tag,n,code in a["rows"]:
    assert type(n) is int and n>0 and t>=last
    last=t
    day=date(2000,1,1)+timedelta(days=t//2)
    assert '2000-11-01'<=str(day)<=a['utc'][:10]
    sat[day.year,a["platforms"][code//10]]+=n
    kind[day.year,str(code%5-1) if code%5 else "unknown"]+=n
    days.add(day)
    cells.add(z)
    county[a['counties'][tag//4],day.year]+=n
    product[a['products'][tag%4],day.year]+=n
    month[day.year,day.month]+=n
assert sum(month.values())==a['total']==d['kpis']['total']
assert county=={(r['JUDET_CODE'],r['YEAR']):r['count'] for r in d['judet_year']}
assert month=={(r['YEAR'],r['MONTH']):r['count'] for r in d['heatmap']}
for r in d['by_year_src']:
    for p in a['products']:
        assert product.pop((p,r['YEAR']),0)==r[p]
assert not product
for z in cells:
    for s in (0,1,1000,1001):
        lat,lon=a['nodes'][str(z+s)]
        assert 43<lat<49 and 20<lon<31
print(a['total'],len(days),len(cells))
for field,counts in [('satellite',sat),('type_year',kind)]:
    for row in d[field]:
        y=row.pop('YEAR')
        for k,v in row.items():
            assert counts.pop((y,k),0)==v
    assert not counts
