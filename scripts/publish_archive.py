"""Generate all dashboard resources from a fixed historical aggregate and active source months."""
from bisect import bisect_right
from collections import Counter
import csv
from datetime import date, datetime, timedelta
import gzip
import hashlib
import json
from pathlib import Path
import sys
from firms_store import Archive, PRODUCTS
from reconcile import dump, save
from update_data import apply, spatial_index, locate

BASE = Path('data/standard.json.gz')
CODES = Path('data/locations.json.gz')
SAT = dict(Terra='MODIS', Aqua='MODIS', N='SNPP', N20='NOAA20', N21='NOAA21')
BINS = [2,5,10,20,50,100,200,500]
LABELS = ['0–<2','2–<5','5–<10','10–<20','20–<50','50–<100','100–<200','200–<500','≥500']


def packed(path, obj):
    path.write_bytes(gzip.compress(dump(obj).encode(),mtime=0))


def empty(props):
    names = {p['cc']:p['cn'] for p in props}
    assert len(names)==42
    d = {k:[] for k in ('by_year_src daynight frp_year by_month heatmap judet_year grid '
                        'grid_time top_frp satellite type_year seen_keys').split()}
    d.update(kpis={},by_judet=[dict(JUDET_CODE=c,JUDET_NAME=names[c]) for c in sorted(names)],
             frp_hist=[dict(bin=v,count=0) for v in LABELS],
             conf_dist=[dict(conf=v,count=0) for v in ['l','n','h','MODIS 0–29','MODIS 30–79','MODIS 80–100']])
    return d, dict(by_jud_month=[],season=dict(nat_doy=[],by_jud_doy=[])), dict(by_uat=[],uat_year=[])


def add(d,j,u,points):
    season = j['season']
    counts = Counter({(r['JUDET_CODE'], r['DECADE']):r['count'] for r in season['by_jud_doy']})
    sat = {r['YEAR']:r for r in d['satellite']}
    types = {r['YEAR']:r for r in d['type_year']}
    conf = {r['conf']:r for r in d['conf_dist']}
    def tally():
        for p in points:
            y,m,day = map(int,p['date'].split('-'))
            k = 3*(m-1)+min(2,(day-1)//10)
            counts[p['jud'],k]+=1
            if y not in sat:
                sat[y] = dict(YEAR=y,**dict.fromkeys(SAT,0))
                types[y] = dict(YEAR=y,**dict.fromkeys(['0','1','2','3','unknown'],0))
            sat[y][p['sat']]+=1
            types[y][p['type'] or 'unknown']+=1
            d['frp_hist'][bisect_right(BINS,p['frp'])]['count']+=1
            c=p['confidence']
            if p['src']=='MODIS':
                c=d['conf_dist'][3+bisect_right([30,80],int(c))]['conf']
            conf[c]['count']+=1
            yield p
    apply(d,j,u,tally())
    d['satellite']=[sat[y] for y in sorted(sat)]
    d['type_year']=[types[y] for y in sorted(types)]
    season['by_jud_doy']=[dict(JUDET_CODE=c,DECADE=k,count=n) for (c,k),n in sorted(counts.items())]
    season['nat_doy']=[dict(DECADE=k,count=sum(n for (c,i),n in counts.items() if i==k)) for k in range(36)]
    for name in ['heatmap','daynight','by_year_src','judet_year','grid_time']:
        d[name].sort(key=lambda r:(r['YEAR'],r.get('MONTH',0)))
    d['by_month'].sort(key=lambda r:r['MONTH'])
    d['frp_year'].sort(key=lambda r:r['year'])
    u['uat_year'].sort(key=lambda r:r['YEAR'])


def point(day,time,sat,lat,lon,frp,dn,conf,kind,bt,ver,unit):
    return dict(date=day,time=time,sat=sat,src=SAT[sat],lat=float(lat),lon=float(lon),
                frp=float(frp),dn=dn,confidence=conf,type=kind,brightness=float(bt) if bt else None,
                version=ver,siruta=unit['siruta'],jud=unit['cc'],uat=unit['name'])


def baseline(path):
    props=spatial_index()[1]
    units={p['siruta']:p for p in props}
    d,j,u=empty(props)
    fingerprint=hashlib.sha256()
    def rows():
        seen=set()
        with gzip.open(path,'rt') as f:
            for r in csv.DictReader(f):
                fingerprint.update(('\t'.join(v for k,v in r.items() if k!='brightness')+'\n').encode())
                t=r['utc']
                p=point(t[:10],t[11:16].replace(':',''),r['platform'],r['lat'],r['lon'],r['frp_mw'],
                        r['dn'],r['confidence'],r['type'],r['brightness'],r['version'],units[r['siruta']])
                k=t,p['sat'],p['lat'],p['lon']
                if k in seen or t>='2026' or p['jud']!=r['county'] or r['stream']!='SP':
                    raise ValueError('Invalid historical record')
                seen.add(k)
                yield p
    add(d,j,u,rows())
    assert [r['YEAR'] for r in d['daynight']]==list(range(2000,2026))
    d['history_sha256']=fingerprint.hexdigest()
    packed(BASE,[d,j,u])
    print('Historical total',u['total'])


def active(store):
    for product,s in store.state.items():
        end=date.fromisoformat(s['through'])
        months={str(date(y,m,1))[:7] for y in range(2026,end.year+1) for m in range(1,13)
                if date(y,m,1)<=end}
        if set(s['months'])!=months or not months:
            raise ValueError('Incomplete monthly index')
        for m,info in sorted(s['months'].items()):
            stream=info['active']
            if stream!=('SP' if 'SP' in info else 'NRT') or stream not in info:
                raise ValueError('Invalid active stream')
            for k,r in sorted(store.read(product,m,stream).items()):
                if k[0]>s['through']:
                    raise ValueError('Record after coverage date')
                yield k,r,stream


def location(lat,lon):
    return f'{lat},{lon}'


def build(storage,stamp):
    store=Archive(storage)
    checked={s.get('checked_utc') for s in store.state.values()}
    if len(checked)!=1:
        raise ValueError('Source timestamps disagree')
    stamp=checked.pop() or stamp
    end=datetime.strptime(stamp,'%Y-%m-%dT%H:%M:%SZ').date()
    if any(s['through']!=str(end) for s in store.state.values()):
        raise ValueError('Incomplete source coverage')
    start=str(end-timedelta(days=4))
    d,j,u=json.loads(gzip.decompress(BASE.read_bytes()))
    codes=json.loads(gzip.decompress(CODES.read_bytes()))
    idx=spatial_index()
    units={p['siruta']:p for p in idx[1]}
    feeds=dict.fromkeys(SAT.values(),0)
    pts=[]
    live=[]
    provisional=excluded=0
    streams=Counter()
    for (day,time,sat,lat,lon),r,kind in active(store):
        current=day>=start
        if current:
            feeds[SAT[sat]]+=1
        loc=location(lat,lon)
        known=loc in codes
        unit=units[codes[loc]] if known and codes[loc] else None
        if not known:
            unit=locate(idx,dict(lat=lat,lon=lon))
        if not unit:
            excluded+=int(current)
            continue
        provisional+=int(not known)
        streams[kind]+=1
        p=point(day,time,sat,lat,lon,r['frp'],r['daynight'],r['confidence'],r['type'],
                r['brightness'] or r['bright_ti4'],r['version'],unit)
        pts.append(p)
        if current:
            live.append(p)
    if not any(feeds.values()):
        raise ValueError('Empty regional window')
    old=u['total']
    add(d,j,u,sorted(pts,key=lambda p:(p['date'],p['time'],p['sat'],p['lat'],p['lon'])))
    assert old+len(pts)==u['total']
    d['kpis']['last_update']=str(end)
    d['coverage']=dict(historical=old,standard=old+streams['SP'],preliminary=streams['NRT'],
                       provisional_location=provisional)
    health={k:dict(state='ok' if v else 'empty',gap=False,window=5,last_valid=stamp) for k,v in feeds.items()}
    recent=dict(points=sorted(live,key=lambda p:(p['date'],p['time']),reverse=True),generated=stamp,
                count=len(live),days_covered=5,feed_rows=feeds,health=health,
                exclusions=dict(unassigned=excluded),unassigned_in_bbox=excluded,revision_candidates=[])
    from daily import publish
    publish(pts,d,stamp)
    save(d,j,u,recent)
    print(d['coverage'],len(live))


if __name__=='__main__':
    if sys.argv[1]=='--baseline':
        baseline(sys.argv[2])
    else:
        build(sys.argv[1],sys.argv[2])
