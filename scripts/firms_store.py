"""Versioned FIRMS source archive. No dashboard state, no geographical filtering."""
import argparse
import calendar
import csv
import hashlib
import io
import json
import math
import os
import re
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PRODUCTS = {'MODIS': {'Terra','Aqua'}, 'VIIRS_NOAA20': {'N20'},
            'VIIRS_NOAA21': {'N21'}, 'VIIRS_SNPP': {'N'}}
FIELDS = ('latitude longitude brightness bright_ti4 scan track acq_date acq_time '
          'satellite instrument confidence version bright_t31 bright_ti5 frp daynight type').split()
BOX = '20.0,43.5,30.0,48.5'
DAY = timedelta(days=1)


def request(endpoint, suffix):
    key = os.environ['FIRMS_API_KEY']
    try:
        url = f'https://firms.modaps.eosdis.nasa.gov/api/{endpoint}/csv/{key}/{suffix}'
        with urllib.request.urlopen(url,timeout=60) as response:
            data = response.read().decode('utf-8-sig')
        if not key or key in data:
            raise ValueError()
        return data
    except Exception:
        raise RuntimeError('FIRMS request failed') from None


def availability(data):
    result = {}
    for r in csv.DictReader(io.StringIO(data), strict=True):
        name = r['data_id']
        if name.endswith('_SP') and name[:-3] in PRODUCTS:
            if name[:-3] in result:
                raise ValueError('Repeated product')
            result[name[:-3]] = date.fromisoformat(r['max_date'])
    if result.keys()!=PRODUCTS.keys():
        raise ValueError('Incomplete NASA availability')
    return result


def windows(start, end):
    while start<=end:
        n = min(5,(end-start).days+1)
        yield start,n
        start += n*DAY


def month_end(month):
    first = date.fromisoformat(month+'-01')
    return first.replace(day=calendar.monthrange(first.year,first.month)[1])


def parse(data, product, kind, start, end):
    reader = csv.DictReader(io.StringIO(data), strict=True)
    names = reader.fieldnames or []
    main = 'brightness' if product=='MODIS' else 'bright_ti4'
    required = set('latitude longitude scan track acq_date acq_time satellite instrument confidence version frp daynight'.split())
    if not required.union({main})<=set(names) or len(names)!=len(set(names)):
        raise ValueError('Unexpected header')
    values = {}
    for r in reader:
        if None in r or None in r.values():
            raise ValueError('Truncated row')
        r = {k:r.get(k,'') for k in FIELDS}
        r['satellite'] = {'SNPP':'N','NOAA20':'N20','NOAA21':'N21'}.get(r['satellite'],r['satellite'])
        r['acq_time'] = r['acq_time'].zfill(4) if r['acq_time'] else ''
        stamp = datetime.strptime(r['acq_date']+r['acq_time'],'%Y-%m-%d%H%M')
        conf = r['confidence']
        ok = (conf.isdigit() and 0<=int(conf)<=100) if product=='MODIS' else conf in ('l','n','h')
        version = r'\d+(?:\.\d+)?' + (r'(?:NRT|RT|URT)' if kind=='NRT' else '')
        if not (ok and start<=stamp.date()<=end and stamp.strftime('%Y-%m-%d%H%M')==r['acq_date']+r['acq_time']
                and r['satellite'] in PRODUCTS[product] and r['instrument']==product.split('_')[0]
                and re.fullmatch(version,r['version']) and r['daynight'] in ('D','N')
                and 20<=float(r['longitude'])<=30 and 43.5<=float(r['latitude'])<=48.5
                and 0<=float(r['frp'])<math.inf and r['type'] in ('','0','1','2','3')
                and all(0<float(r[k])<math.inf for k in (main,'scan','track'))
                and all(not r[k] or re.fullmatch(r'\d+(?:\.\d+)?',r[k]) for k in
                        'latitude longitude brightness bright_ti4 scan track bright_t31 bright_ti5 frp'.split())):
            raise ValueError('Invalid observation')
        k = (r['acq_date'],r['acq_time'],r['satellite'],float(r['latitude']),float(r['longitude']))
        if k in values and values[k]!=r:
            raise ValueError('Conflicting pixel')
        values[k]=r
    return values


def encode(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out,FIELDS,lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows[k] for k in sorted(rows))
    return out.getvalue().encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def fetch(product,kind,start,end):
    rows = {}
    for day,n in windows(start,end):
        data = request('area',f'{product}_{kind}/{BOX}/{n}/{day}')
        rows.update(parse(data,product,kind,day,day+(n-1)*DAY))
        time.sleep(.4)
    return rows


class Archive:
    def __init__(self,root,init=False):
        self.root = Path(root)
        self.index = self.root/'index.json'
        self.state = ({p:{'months':{}} for p in PRODUCTS} if init else json.loads(self.index.read_text()))
        if set(self.state)!=set(PRODUCTS) or (init and self.index.exists()):
            raise ValueError('Invalid archive')

    def read(self,p,m,kind):
        info = self.state[p]['months'].get(m,{}).get(kind)
        if not info:
            return {}
        data = (self.root/info['file']).read_bytes()
        if digest(data)!=info['sha256']:
            raise ValueError('Checksum mismatch')
        rows = parse(data.decode(),p,kind,date.fromisoformat(m+'-01'),month_end(m))
        if len(rows)!=info['rows']:
            raise ValueError('Count mismatch')
        return rows

    def write(self,p,m,kind,rows):
        meta = self.state[p]['months'].setdefault(m,{})
        path = self.root/kind/p/(m+'.csv')
        path.parent.mkdir(parents=True,exist_ok=True)
        data = encode(rows)
        path.write_bytes(data)
        meta[kind] = dict(file=str(path.relative_to(self.root)),rows=len(rows),sha256=digest(data))
        meta['active'] = 'SP' if 'SP' in meta else 'NRT'

    def save(self):
        for p,s in self.state.items():
            for m,info in s['months'].items():
                if info['active']!=('SP' if 'SP' in info else 'NRT'):
                    raise ValueError('Invalid active stream')
                for kind in ('SP','NRT'):
                    if kind in info:
                        self.read(p,m,kind)
        self.index.write_text(json.dumps(self.state,indent=2,sort_keys=True)+'\n')

    def ingest(self,p,rows,start,end):
        months = {str(start+i*DAY)[:7] for i in range((end-start).days+1)}
        for m in sorted(months):
            prior = self.read(p,m,'NRT')
            prior.update({k:v for k,v in rows.items() if k[0][:7]==m})
            self.write(p,m,'NRT',prior)
        self.state[p]['through'] = str(end)

    def sync(self,p,today,download=fetch):
        prior = date.fromisoformat(self.state[p]['through'])
        if prior>today:
            raise ValueError('Archive in future')
        start = min(prior,today-4*DAY)
        for day,n in windows(start,today):
            last = day+(n-1)*DAY
            rows = download(p,'NRT',day,last)
            self.ingest(p,rows,day,last)

    def promote(self,p,m,limit,today,download=fetch):
        first,last = date.fromisoformat(m+'-01'),month_end(m)
        meta = self.state[p]['months'][m]
        if 'SP' in meta or last>limit or last>=today:
            return
        rows = download(p,'SP',first,last)
        if not rows:
            print(f'::warning::{p} {m} empty standard month, retained NRT')
            meta.pop('pending',None)
            return
        checksum = digest(encode(rows))
        pending = meta.get('pending',{})
        if pending.get('sha256')!=checksum:
            meta['pending'] = dict(sha256=checksum,first_seen=str(today),rows=len(rows))
            return
        if pending['first_seen']>=str(today):
            return
        self.write(p,m,'SP',rows)
        meta.pop('pending')
        meta['promoted'] = str(today)

    def seed(self,folder):
        start,end = date(2026,1,1),date(2026,12,22)
        for p in PRODUCTS:
            for kind in ['NRT','SP']:
                rows = {}
                for day,n in windows(start,end):
                    data = (Path(folder)/f'{p}_{kind}_{day}.csv').read_text()
                    rows.update(parse(data,p,kind,day,day+(n-1)*DAY))
                if kind=='NRT':
                    self.ingest(p,rows,start,end)
                else:
                    for m in self.state[p]['months']:
                        if m<=('2026-10' if p=='MODIS' else '2026-09'):
                            part = {k:v for k,v in rows.items() if k[0][:7]==m}
                            if not part:
                                raise ValueError('Missing standard seed')
                            self.write(p,m,kind,part)


def main():
    args = argparse.ArgumentParser()
    args.add_argument('directory')
    args.add_argument('--seed')
    args.add_argument('--check',action='store_true')
    opt = args.parse_args()
    store = Archive(opt.directory,init=bool(opt.seed))
    today = datetime.now(timezone.utc).date()
    errors = []
    if opt.seed:
        store.seed(opt.seed)
    elif not opt.check:
        for p in PRODUCTS:
            try:
                store.sync(p,today)
            except Exception as exc:
                errors.append(p+' NRT '+type(exc).__name__)
        try:
            limits = availability(request('data_availability','all'))
            for p,s in store.state.items():
                s['sp_available'] = str(limits[p])
                for m in sorted(s['months']):
                    try:
                        store.promote(p,m,limits[p],today)
                    except Exception as exc:
                        errors.append(p+' '+m+' SP '+type(exc).__name__)
        except Exception as exc:
            errors.append('metadata '+type(exc).__name__)
    if not errors and not opt.check and not opt.seed:
        checked = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        for info in store.state.values():
            info['checked_utc'] = checked
    store.save()
    for p,s in store.state.items():
        print(p,s['through'],sum(v[v['active']]['rows'] for v in s['months'].values()))
    if errors:
        print('::error::' + ', '.join(errors))
        raise SystemExit(2)


if __name__=='__main__':
    main()
