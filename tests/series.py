"""Cross-check every time series in the distributed dashboard."""
from collections import Counter
import json
from pathlib import Path
from math import isclose


def check():
    d,j,u=[json.loads(Path(f+'.json').read_text()) for f in ('fires_data','judete_timeseries','uat_stats')]
    n=d['kpis']['total']
    cov=d['coverage']
    assert n==cov['standard']+cov['preliminary']
    assert 0<cov['historical']<=cov['standard']
    assert 0<=cov['provisional_location']<=n-cov['historical']
    years={r['YEAR']:r['D']+r['N'] for r in d['daynight']}
    assert sum(v for y,v in years.items() if y<2026)==cov['historical']
    for group in ('satellite','type_year','by_year_src'):
        assert len(d[group])==len(years)
        assert {r['YEAR']:sum(r.values())-r['YEAR'] for r in d[group]}==years
    for sat,src in zip(d['satellite'],d['by_year_src']):
        assert sat['YEAR']==src['YEAR']
        assert sat['Terra']+sat['Aqua']==src['MODIS']
        assert [sat[k] for k in ('N','N20','N21')]==[src[k] for k in ('SNPP','NOAA20','NOAA21')]
    for group in ('conf_dist','frp_hist'):
        assert sum(r['count'] for r in d[group])==n
    season=j['season']
    assert len(season['nat_doy'])==36
    cells=Counter()
    counties=Counter()
    for r in season['by_jud_doy']:
        cells[r['DECADE']]+=r['count']
        counties[r['JUDET_CODE'],1+r['DECADE']//3]+=r['count']
    assert cells=={r['DECADE']:r['count'] for r in season['nat_doy']}
    assert counties=={(r['JUDET_CODE'],r['MONTH']):r['count'] for r in j['by_jud_month']}
    annual={r['year']:r for r in d['frp_year']}
    assert set(annual)==set(years)
    for table in (u['uat_year'], d['grid_time'], d['judet_year']):
        totals=Counter()
        maxima=Counter()
        for r in table:
            y=r['YEAR']
            assert abs(r['frp_sum']/r['count']-r['frp_mean'])<=0.005000001
            totals[y]+=r['frp_sum']
            maxima[y]=max(maxima[y],r['frp_max'])
        for y,a in annual.items():
            assert isclose(a['frp_sum'],totals[y],abs_tol=1e-6)
            assert maxima[y]==a['frp_max']
            assert abs(a['frp_sum']/years[y]-a['frp_mean'])<=0.005000001
    for table in (d['by_month'],d['grid'],u['by_uat'],d['by_judet'],j['by_jud_month']):
        assert isclose(sum(r['frp_sum'] for r in table),sum(r['frp_sum'] for r in annual.values()),abs_tol=1e-6)
    recent=json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
    assert sum(recent['feed_rows'].values())==recent['count']+recent['unassigned_in_bbox']
    assert recent['generated'][:10]==d['kpis']['last_update']
    print(n,'observations, all series reconciled')


if __name__=='__main__':
    check()
