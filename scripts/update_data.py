"""Validate all NRT feeds before a single Git publication. Run at repository root."""
from collections import Counter
import csv
import hashlib
import io
import json
import math
import os
import re
import tempfile
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from shapely import STRtree
from shapely.geometry import Point, shape
from reconcile import rollup, save

BBOX = '20.25,43.61,29.72,48.27'
DAYS = 5
SOURCES = {'VIIRS_SNPP_NRT':'SNPP', 'VIIRS_NOAA20_NRT':'NOAA20',
           'VIIRS_NOAA21_NRT':'NOAA21', 'MODIS_NRT':'MODIS'}
FILES = ('fires_data.json','fires_data.js','judete_timeseries.json','judete_timeseries.js',
         'uat_stats.json','recent_fires.js')


SATELLITES = {'SNPP': {'N','SNPP'}, 'NOAA20': {'N20','NOAA20'},
              'NOAA21': {'N21','NOAA21'}, 'MODIS': {'Terra','Aqua'}}
MAX_WINDOW = 10


def fetch(src, days=DAYS):
    key = os.environ.get('FIRMS_API_KEY')
    if not key:
        raise RuntimeError('Missing FIRMS_API_KEY')
    url = f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/{src}/{BBOX}/{days}'
    try:
        with urllib.request.urlopen(url,timeout=60) as response:
            if response.status != 200:
                raise ValueError()
            return response.read().decode('utf-8-sig')
    except Exception:
        raise RuntimeError(f'FIRMS unavailable for {src}') from None


def parse_csv(content, src, now, *, allow_empty=False, days=DAYS):
    reader = csv.DictReader(io.StringIO(content), strict=True)
    required = {'latitude','longitude','acq_date','acq_time','satellite','frp','daynight',
                'version','confidence','brightness' if src == 'MODIS' else 'bright_ti4'}
    names = reader.fieldnames or []
    if not required.issubset(names) or len(set(names)) != len(names):
        raise ValueError('Invalid header for '+src)
    result = []
    for row in reader:
        if None in row or None in row.values():
            raise ValueError('Truncated CSV')
        day, time = row['acq_date'], row['acq_time'].zfill(4)
        stamp = datetime.strptime(day+' '+time,'%Y-%m-%d %H%M').replace(tzinfo=timezone.utc)
        lat,lon,frp,bt = [float(row[k]) for k in ('latitude','longitude','frp',
                                             'brightness' if src=='MODIS' else 'bright_ti4')]
        if not (20.25 <= lon <= 29.72 and 43.61 <= lat <= 48.27 and math.isfinite(frp)
                and frp >= 0 and math.isfinite(bt) and bt > 0 and row['daynight'] in ('D','N')
                and re.fullmatch('[a-zA-Z0-9_-]+',row['satellite']) and row['version']
                and row['confidence'] and stamp.strftime('%Y-%m-%d %H%M') == day+' '+time
                and row['acq_time'].isdigit() and stamp <= now
                and (now.date()-stamp.date()).days <= days):
            raise ValueError('Invalid observation for '+src)
        # FIRMS may include the preceding UTC date at the range boundary.
        # Validate its rows but keep only the requested calendar dates.
        if (now.date()-stamp.date()).days == days:
            continue
        confidence = row['confidence']
        if src == 'MODIS':
            valid = confidence.isdecimal() and 0 <= int(confidence) <= 100
        else:
            valid = confidence.lower() in ('l','n','h')
        if (not valid or row['satellite'] not in SATELLITES[src]
                or not re.fullmatch(r'\d+(?:\.\d+)?(?:NRT|RT|URT)', row['version'])):
            raise ValueError('Product metadata mismatch')
        extra = {}
        for field in ('scan','track'):
            if field in row:
                value = float(row[field])
                if not math.isfinite(value) or value <= 0:
                    raise ValueError('Invalid pixel size')
                extra[field] = value
        result.append(dict(**extra,lat=lat,lon=lon,date=day,time=time,src=src,sat=row['satellite'],
                           dn=row['daynight'],frp=frp,brightness=bt,version=row['version'],
                           confidence=row['confidence']))
    if not result and not allow_empty:
        raise ValueError('Empty feed requires verification for '+src)
    return result


def spatial_index():
    features = json.loads(Path('uat.geojson').read_text())['features']
    return STRtree([shape(f['geometry']) for f in features]), [f['properties'] for f in features]


def locate(index, p):
    tree, props = index
    pt = Point(p['lon'],p['lat'])
    hits = tree.query(pt,predicate='intersects')
    if len(hits) == 1 and tree.geometries[hits[0]].contains(pt):
        return props[hits[0]]
    return None


def key(p):
    terms = [p[k] for k in ('date','time','lat','lon','src','sat')]
    terms[-1] = dict(SNPP="N",NOAA20="N20",NOAA21="N21").get(terms[-1],terms[-1])
    return hashlib.sha256(json.dumps(terms).encode()).hexdigest()


def legacy_match(p, old):
    # The previous exporter stored coordinates at 4 decimals and FRP at 1.
    # Restrict this fallback to legacy rows, not modern neighbouring pixels.
    rounded = dict(p, lat=round(p['lat'],4), lon=round(p['lon'],4))
    prior = old.get(key(rounded))
    return (prior is not None and 'siruta' not in prior
            and prior['dn']==p['dn'] and prior['frp']==round(p['frp'],1))


def index_by(rows, *keys):
    table = {tuple(r[k] for k in keys):r for r in rows}
    if len(table) != len(rows):
        raise ValueError('Repeated aggregation key')
    def get(**fields):
        k = tuple(fields[x] for x in keys)
        if k not in table:
            table[k] = fields
            rows.append(fields)
        return table[k]
    return get


def accumulate(r, frp, full=True):
    n = r.get('count',0)
    r['count'] = n+1
    # Unknown historical sums/maxima cannot be inferred from a new point.
    if n and 'frp_mean' not in r:
        return
    total = round(r.get('frp_sum',r.get('_sum',r.get('frp_mean',0)*n))+frp,6)
    if full and (not n or 'frp_sum' in r):
        r['frp_sum'] = total
    else:
        if n and '_sum' not in r and 'frp_sum' not in r:
            r['estimated_sum'] = True
        r['_sum'] = total
    if full and (not n or 'frp_max' in r):
        r['frp_max'] = max(r.get('frp_max',0),frp)
    r['frp_mean'] = round(total/(n+1),2)


def apply(d,jt,u,points):
    year = index_by(d['by_year_src'],'YEAR')
    night = index_by(d['daynight'],'YEAR')
    fy = index_by(d['frp_year'],'year')
    month = index_by(d['by_month'],'MONTH')
    hm = index_by(d['heatmap'],'YEAR','MONTH')
    jm = index_by(jt['by_jud_month'],'JUDET_CODE','MONTH')
    jy = index_by(d['judet_year'],'JUDET_CODE','YEAR')
    grid = index_by(d['grid'],'LAT_BIN','LON_BIN')
    gy = index_by(d['grid_time'],'YEAR','LAT2','LON2')
    ua = index_by(u['by_uat'],'UAT_SIRUTA')
    uy = index_by(u['uat_year'],'YEAR','UAT_SIRUTA')
    names = {r['JUDET_CODE']:r['JUDET_NAME'] for r in d['by_judet']}
    for p in points:
        y,m = map(int,p['date'].split('-')[:2])
        cc,sir,frp = p['jud'],p['siruta'],p['frp']
        a,b = round(p['lat']*10)/10,round(p['lon']*10)/10
        ys = year(YEAR=y,**dict.fromkeys(SOURCES.values(),0))
        n = sum(ys[s] for s in SOURCES.values())
        ys[p['src']] += 1
        night(YEAR=y,D=0,N=0)[p['dn']] += 1
        hm(YEAR=y,MONTH=m,count=0)['count'] += 1
        annual = fy(year=y)
        annual['frp_max'] = max(annual.get('frp_max',0),frp)
        if not n or 'frp_sum' in annual:
            annual['frp_sum'] = round(annual.get('frp_sum',0)+frp,6)
            annual['frp_mean'] = round(annual['frp_sum']/(n+1),2)
        accumulate(month(MONTH=m),frp)
        accumulate(jm(JUDET_CODE=cc,MONTH=m),frp)
        accumulate(jy(JUDET_CODE=cc,YEAR=y,JUDET_NAME=names[cc]),frp)
        accumulate(grid(LAT_BIN=a,LON_BIN=b),frp)
        accumulate(gy(YEAR=y,LAT2=a,LON2=b),frp)
        accumulate(ua(UAT_SIRUTA=sir,UAT_CC=cc,UAT_NAME=p['uat']),frp)
        accumulate(uy(YEAR=y,UAT_SIRUTA=sir,UAT_CC=cc),frp)
        if len(d['top_frp']) >= 20 and frp <= d['top_frp'][-1]['FRP']:
            continue
        d['top_frp'].append(dict(ACQ_DATE=p['date'],LATITUDE=p['lat'],LONGITUDE=p['lon'],
            FRP=frp,BRIGHTNESS=p['brightness'],SOURCE=p['src'],SATELLITE=p['sat'],
            DAYNIGHT=p['dn'],JUDET_NAME=names[cc]))
        d['top_frp'] = sorted(d['top_frp'],key=lambda r:-r['FRP'])[:20]
    d['top_frp'] = sorted(d['top_frp'],key=lambda r:-r['FRP'])[:20]
    rollup(d,jt,u)


def update(now, download=fetch):
    d,jt,u = [json.loads(Path(p).read_text()) for p in FILES[0:5:2]]
    recent = json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
    last = datetime.fromisoformat(recent['generated'].replace('Z','+00:00'))
    if last > now or (now.date()-last.date()).days >= MAX_WINDOW:
        raise ValueError('Gap exceeds overlap. Backfill required.')
    raw, feeds, health = [], {}, {}
    stamp = now.strftime('%Y-%m-%dT%H:%M:%SZ')
    cutoff = (now.date()-timedelta(days=DAYS-1)).isoformat()
    retired = set(os.environ.get('FIRMS_RETIRED','').split())
    if not retired.issubset(SOURCES.values()):
        raise ValueError('Unknown retired product')
    for product, name in SOURCES.items():
        previous = recent.get('health', {}).get(name, {})
        checked = previous.get('last_valid') or recent['generated']
        elapsed = (now.date()-datetime.fromisoformat(checked.replace('Z','+00:00')).date()).days
        window = min(MAX_WINDOW, max(DAYS, elapsed+1))
        info = health[name] = dict(last_valid=checked, window=window,
                                   gap=previous.get('gap') or elapsed >= MAX_WINDOW)
        if name in retired:
            feeds[name] = 0
            info.update(state='retired', gap=bool(previous.get('gap')))
            continue
        try:
            content = download(product) if window == DAYS else download(product,window)
            batch = parse_csv(content, name, now, allow_empty=True, days=window)
        except (RuntimeError, ValueError, csv.Error, OverflowError) as exc:
            feeds[name] = 0
            info['state'] = 'offline' if isinstance(exc,RuntimeError) else 'invalid'
            print(f'::warning::{name}: {info["state"]}')
            continue
        feeds[name] = sum(p['date'] >= cutoff for p in batch)
        info.update(state='ok' if feeds[name] else 'empty', last_valid=stamp,
                    recovered_rows=len(batch)-feeds[name],
                    platforms=dict(Counter(p['sat'] for p in batch)))
        raw.extend(batch)
    if not any(feeds.values()):
        raise ValueError('No valid current observations. Retain previous snapshot.')
    if any(v['gap'] or v['state'] not in ('ok','retired') for v in health.values()):
        print('::warning::Check product coverage and archive gaps')
    exclusions = Counter()
    revisions = {}
    idx = spatial_index()
    old = {key(p):p for p in recent['points']}
    seen = set(d['seen_keys']) | set(old)
    added = []
    skipped = 0
    for p in raw:
        k = key(p)
        prior = old.get(k)
        if prior and any(prior.get(f) != p.get(f) for f in ('frp','dn','confidence','version','brightness')):
            revisions[k] = p
        if k in seen or legacy_match(p, old):
            continue
        props = locate(idx,p)
        if props is None:
            hits = idx[0].query(Point(p['lon'],p['lat']),predicate='intersects')
            exclusions['overlap' if len(hits)>1 else 'boundary' if len(hits) else 'outside_uat'] += 1
            skipped += 1
            continue
        p.update(jud=props['cc'],uat=props['name'],siruta=props['siruta'])
        seen.add(k)
        added.append(p)
        old[k] = p
    before = d['kpis']['total']
    apply(d,jt,u,added)
    if before+len(added) != d['kpis']['total']:
        raise ValueError('Unexpected total')
    d['seen_keys'] = sorted(seen)
    d['kpis']['last_update'] = now.date().isoformat()
    cutoff = (now.date()-timedelta(days=DAYS-1)).isoformat()
    points = sorted((p for p in old.values() if p['date']>=cutoff),
                    key=lambda p:(p['date'],p['time']),reverse=True)
    recent = dict(points=points,count=len(points),generated=now.strftime('%Y-%m-%dT%H:%M:%SZ'),
                  days_covered=DAYS,unassigned_in_bbox=skipped,feed_rows=feeds, health=health,
                  exclusions=dict(exclusions), revision_candidates=list(revisions.values()))
    root = Path.cwd()
    with tempfile.TemporaryDirectory(dir=root) as temp:
        try:
            os.chdir(temp)
            save(d,jt,u,recent)
            from validate import validate
            validate(root)
        finally:
            os.chdir(root)
        for name in FILES:
            os.replace(Path(temp)/name, name)
    print(f'New observations {len(added)}, outside or ambiguous {skipped}')


if __name__ == '__main__':
    raise SystemExit('Use publish_archive.py with the FIRMS archive')
