"""Independent consistency checks. No application or ingest imports."""
from collections import Counter
from datetime import date, datetime
from pathlib import Path
import math
import json


def unique(rows,*keys):
    result = {tuple(r[k] for k in keys):r for r in rows}
    assert len(result)==len(rows)
    return result


def sums(rows,*keys):
    unique_keys = Counter()
    for r in rows:
        assert type(r['count']) is int and r['count']>0
        for field in ('frp_max','frp_mean','frp_sum','_sum'):
            if field in r:
                assert math.isfinite(r[field]) and r[field]>=0
        unique_keys[tuple(r[k] for k in keys)] += r['count']
    return unique_keys


def validate(root=Path('.')):
    if not __debug__:
        raise RuntimeError('Assertions required')
    d,j,u = [json.loads(Path(name+'.json').read_text()) for name in
             ('fires_data','judete_timeseries','uat_stats')]
    for obj,name,var in [(d,'fires_data','FIRES'),(j,'judete_timeseries','JT')]:
        assert json.loads(Path(name+'.js').read_text().removeprefix('window.__'+var+'__=').rstrip(';'))==obj
    codes = {p['siruta']:p['cc'] for p in (f['properties'] for f in
             json.loads((root/'uat.geojson').read_text())['features'])}
    counties = {f['properties']['code'] for f in json.loads((root/'judete_exact.geojson').read_text())['features']}
    assert len(codes)==3186 and set(codes.values())==counties and len(counties)==42
    for row in u['by_uat']+u['uat_year']:
        assert row['UAT_CC']==codes[row['UAT_SIRUTA']]
    for rows,keys in [(u['by_uat'],'UAT_SIRUTA'),(u['uat_year'],'UAT_SIRUTA YEAR'),
        (d['judet_year'],'JUDET_CODE YEAR'),(d['by_judet'],'JUDET_CODE'),(d['grid'],'LAT_BIN LON_BIN'),
        (d['grid_time'],'LAT2 LON2 YEAR'),(j['by_jud_month'],'JUDET_CODE MONTH'),
        (d['by_month'],'MONTH'),(d['heatmap'],'YEAR MONTH'),(d['frp_year'],'year')]:
        unique(rows,*keys.split())
    assert d['judet_year']==j['by_jud_year'] and d['by_judet']==j['by_judet_total']
    assert sums(u['by_uat'],'UAT_SIRUTA')==sums(u['uat_year'],'UAT_SIRUTA')
    assert sums(d['by_judet'],'JUDET_CODE')==sums(u['by_uat'],'UAT_CC')==sums(j['by_jud_month'],'JUDET_CODE')
    assert sums(u['uat_year'],'UAT_CC','YEAR')==sums(d['judet_year'],'JUDET_CODE','YEAR')
    assert sums(d['grid_time'],'LAT2','LON2')==sums(d['grid'],'LAT_BIN','LON_BIN')
    assert sums(d['by_month'],'MONTH')==sums(d['heatmap'],'MONTH')==sums(j['by_jud_month'],'MONTH')
    for r in d['heatmap']:
        assert date(r['YEAR'],r['MONTH'],1)<=date.fromisoformat(d['kpis']['last_update'])
    for r in d['grid']:
        assert 43.5<=r['LAT_BIN']<=48.4 and 20.1<=r['LON_BIN']<=29.9
    for r in d['grid']+u['by_uat']+d['by_judet']:
        assert abs(r['frp_sum']/r['count']-r['frp_mean'])<=0.005000001
    def annual(k,fields):
        result={}
        for y,r in unique(d[k],'YEAR').items():
            assert all(type(r[f]) is int and r[f]>=0 for f in fields)
            result[y]=sum(r[f] for f in fields)
        return result
    a = annual('by_year_src',['MODIS','SNPP','NOAA20','NOAA21'])
    assert a==annual('daynight',['D','N'])==sums(d['grid_time'],'YEAR')==sums(d['heatmap'],'YEAR')==sums(u['uat_year'],'YEAR')
    assert sum(a.values())==d['kpis']['total']==j['national_stats']['total_count']==u['total']
    assert len(set(d['seen_keys']))==len(d['seen_keys'])
    top=d['top_frp']
    assert len(top)==20 and top==sorted(top,key=lambda r:-r['FRP'])
    assert top[0]['FRP']==d['kpis']['frp_max']==max(r['frp_max'] for r in d['frp_year'])
    for r in top:
        date.fromisoformat(r['ACQ_DATE'])
        assert 43.61<=r['LATITUDE']<=48.27 and 20.25<=r['LONGITUDE']<=29.72
    recent=json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
    if 'feed_rows' in recent:
        feeds = recent['feed_rows']
        assert set(feeds)=={'SNPP','NOAA20','NOAA21','MODIS'}
        assert all(type(n) is int and n>=0 for n in feeds.values()) and any(feeds.values())
    if 'health' in recent:
        assert recent['health'].keys()==feeds.keys()
        for name, info in recent['health'].items():
            assert info['state'] in ('ok','empty','invalid','offline','retired')
            assert (info['state']=='ok') == bool(feeds[name])
            assert 5<=info['window']<=10 and type(info['gap']) is bool
            assert info['last_valid'] <= recent['generated']
        assert sum(recent['exclusions'].values())==recent['unassigned_in_bbox']
    assert recent['count']==len(unique(recent['points'],'date','time','lat','lon','src','sat'))
    for p in recent['points']:
        datetime.strptime(p['date']+p['time'],'%Y-%m-%d%H%M')
        assert p['jud'] in counties and p['frp']>=0 and math.isfinite(p['frp'])
        assert 43.61<=p['lat']<=48.27 and 20.25<=p['lon']<=29.72
    print('Validated',sum(a.values()),'records,',len(u['uat_year']),'UAT/year rows')


if __name__=='__main__':
    validate()
