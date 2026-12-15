"""One-time migration of the 714d58b schema. Run from repository root."""
import json
from collections import Counter
from pathlib import Path
from shapely import make_valid
from shapely.geometry import shape, mapping, MultiPolygon


def dump(obj):
    return json.dumps(obj, separators=(',', ':'), allow_nan=False)


def save(d, jt, u, recent):
    for stem, obj, name in [('fires_data', d, '__FIRES__'), ('judete_timeseries', jt, '__JT__'),
                            ('uat_stats', u, None), ('recent_fires', recent, '__RECENT__')]:
        body = dump(obj)
        if stem != 'recent_fires':
            Path(stem + '.json').write_text(body)
        if name:
            Path(stem + '.js').write_text(f'window.{name}={body};')


def rollup(d, jt, u):
    for r in d['grid'] + u['by_uat']:
        r['frp_mean'] = round(r['frp_sum'] / r['count'], 2)
    for j in d['by_judet']:
        rows = [r for r in u['by_uat'] if r['UAT_CC'] == j['JUDET_CODE']]
        n = sum(r['count'] for r in rows)
        total = round(sum(r['frp_sum'] for r in rows), 6)
        j.update(count=n, frp_sum=total, frp_mean=round(total/n, 2),
                 frp_max=max(r['frp_max'] for r in rows))
    jt['by_judet_total'] = d['by_judet']
    jt['by_jud_year'] = d['judet_year']
    n = sum(r['count'] for r in d['by_judet'])
    jt['national_stats'] = dict(total_count=n, **{
        'mean_'+k: round(sum(j[k] for j in d['by_judet'])/len(d['by_judet']), 2)
        for k in ('count', 'frp_mean', 'frp_sum', 'frp_max')})
    annual = {r['YEAR']: r['D'] + r['N'] for r in d['daynight']}
    peak = max(annual, key=annual.get)
    d['kpis'].update(total=n, year_peak=peak, year_peak_count=annual[peak],
                     frp_max=max(r['frp_max'] for r in d['by_judet']),
                     frp_mean=round(sum(r['frp_sum'] for r in d['by_judet'])/n, 2),
                     night_pct=round(100*sum(r['N'] for r in d['daynight'])/n, 1))
    u['total'] = n


def migrate():
    d, jt, u, geo = [json.loads(Path(p).read_text()) for p in
                     ('fires_data.json','judete_timeseries.json','uat_stats.json','uat.geojson')]
    recent = json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
    assert d['kpis']['total'] == 458518 and 'legacy' not in d
    for f in geo['features']:
        poly = shape(f['geometry'])
        if not poly.is_valid:
            parts = [p for p in make_valid(poly).geoms if p.geom_type == 'Polygon']
            fixed = MultiPolygon(parts)
            assert fixed.is_valid and abs(poly.area-fixed.area) < 2e-8
            f['geometry'] = mapping(fixed)
    from shapely import STRtree, Point
    tree = STRtree([shape(f['geometry']) for f in geo['features']])
    for p in recent['points']:
        matches = tree.query(Point(p['lon'],p['lat']),predicate='within')
        if len(matches) != 1 or geo['features'][matches[0]]['properties']['cc'] != p['jud']:
            p['unassigned'] = True
    codes = {f['properties']['siruta']:f['properties']['cc'] for f in geo['features']}
    counts = Counter()
    for r in u['uat_year']:
        cc = codes[r['UAT_SIRUTA']]
        assert r['UAT_CC'] in ('',cc)
        r['UAT_CC'] = cc
        counts[r['YEAR'],cc] += r['count']
    names = {r['JUDET_CODE']:r['JUDET_NAME'] for r in d['by_judet']}
    d['judet_year'] = [r for r in d['judet_year'] if r['YEAR'] < 2026]
    for (year, cc), count in sorted(counts.items()):
        if year == 2026:
            d['judet_year'].append(dict(YEAR=year, JUDET_CODE=cc, JUDET_NAME=names[cc], count=count))
    # Only 2026 is incomplete. Earlier annual totals and the all-years grid agree.
    cells = Counter({(r['LAT_BIN'],r['LON_BIN']):r['count'] for r in d['grid']})
    d['grid_time'] = [r for r in d['grid_time'] if r['YEAR'] < 2026]
    for r in d['grid_time']:
        cells[r['LAT2'],r['LON2']] -= r['count']
    assert min(cells.values()) >= 0 and sum(cells.values()) == 28746
    d['grid_time'].extend(dict(YEAR=2026,LAT2=a,LON2=b,count=n)
                          for (a,b),n in cells.items() if n)
    for r in d['frp_year']:
        if r['year'] == 2026:
            del r['frp_mean'], r['frp_sum']
    d['legacy'] = {k:d['kpis'].pop(k) for k in ('frp_median','total_veg')}
    d['legacy']['size'] = 434997
    d['legacy']['fields'] = ['type_year','satellite','frp_hist','conf_dist']
    d['legacy']['through'] = recent['generated']
    rollup(d,jt,u)
    assert d['kpis']['total'] == 458518
    Path('uat.geojson').write_text(dump(geo))
    save(d,jt,u,recent)


if __name__ == '__main__':
    migrate()
