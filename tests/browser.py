"""End-to-end checks for the same revision of the static site and data.

Run from repository root with a local server. BASE_URL may identify a deployed
copy. CAPTURES sets the directory for screenshots and downloaded files.
"""
import csv
import json
import os
from pathlib import Path
import shutil
from statistics import linear_regression
import time
from urllib.parse import urlparse, parse_qs

from PIL import Image
from playwright.sync_api import sync_playwright


url = os.getenv('BASE_URL', 'http://127.0.0.1:8765/')
out = Path(os.getenv('CAPTURES', 'test-results'))
out.mkdir(exist_ok=True, parents=True)
d = json.loads(Path('fires_data.json').read_text())
u = json.loads(Path('uat_stats.json').read_text())
areas = json.loads(Path('areas.json').read_text())
recent = json.loads(Path('recent_fires.js').read_text().split('=', 1)[1].strip().rstrip(';'))
counts = {r['YEAR']: r['D'] + r['N'] for r in d['daynight']}
n = sum(counts.values())
counties = {r['JUDET_CODE']: r['count'] for r in d['by_judet']}
units = {r['UAT_SIRUTA']: r['count'] for r in u['by_uat']}
shapes = json.loads(Path('uat.geojson').read_text())['features']
errors = []

# Observe the library's real layers without adding test APIs to the application.
observer = """
window.mapsForTest = [];
document.addEventListener('load', event => {
  if (event.target.src?.endsWith('/leaflet.js'))
    L.Map.addInitHook(function(){mapsForTest.push(this);});
},true);
window.mapLayers = (i=0) => {
  const found={choro:[],uat:[],grid:[],points:[],heat:[]};
  mapsForTest[i].eachLayer(l=>{
    if(l instanceof L.HeatLayer)found.heat.push(...l._latlngs);
    else if(l instanceof L.CircleMarker)found.points.push(l);
    else if(l instanceof L.Rectangle)found.grid.push(l);
    else if(l instanceof L.Polygon && l.options.interactive){
      if(l.feature?.properties.siruta)found.uat.push(l);
      if(l.feature?.properties.code)found.choro.push(l);
    }
  });
  return found;
};
"""


def check(got, expected):
    assert got == expected, (got, expected, p.url)


def number(value):
    return None if value == '—' else float(value.replace('.', '').replace(',', '.'))


def total(selector='#k-tot'):
    return number(p.inner_text(selector))


def stat_total():
    return total('#stat-count strong')


def shot(name):
    p.evaluate('document.fonts.ready.then(()=>true)')
    p.screenshot(path=out / (name + '.png'))


def width():
    w = p.evaluate('document.documentElement.scrollWidth-innerWidth')
    assert w <= 1, (p.url, w)


def query(key):
    return parse_qs(urlparse(p.url).query).get(key, [None])[0]


def ready():
    p.wait_for_function("document.body.dataset.ready==='true'")
    p.wait_for_function("document.querySelector('#header .brand img')?.naturalWidth>0")
    if p.locator('#map:visible').count():
        p.wait_for_function("document.querySelector('#map .relief')?.naturalWidth>0")


def visit(params=''):
    p.goto(url + params, wait_until='load')
    ready()


def button(action):
    return p.locator('[data-a="' + action + '"]:visible').first


def click(action):
    button(action).click()


def download(sel, name, ext='png'):
    with p.expect_download() as dl:
        p.locator(sel).first.click()
    dest = out / (name + '.' + ext)
    dl.value.save_as(dest)
    if ext == 'csv':
        with dest.open(encoding='utf-8-sig', newline='') as f:
            dialect = csv.Sniffer().sniff(f.readline(), delimiters=',;\t')
            f.seek(0)
            rows = list(csv.reader(f, dialect))
            assert len(rows) >= 2 and len(rows[0]) > 1, rows[:2]
            return rows
    with Image.open(dest) as im:
        assert im.format == 'PNG' and im.getcolors(10) is None
        if name.startswith('export'):
            center = im.crop((0, 70, im.width, im.height - 100))
            assert im.height > 400 and center.getcolors(100) is None


def export_map(name):
    click('export')
    download('[data-a="png"]', 'export-' + name)


def choose(key, v):
    p.select_option('#' + key, str(v))


def layer_sizes():
    return p.evaluate("""() => Object.fromEntries(Object.entries(mapLayers())
        .filter(([,rows])=>rows.length).map(([k,rows])=>[k,rows.length]))""")


def chart(name='annual', index=0):
    return p.evaluate("""([id,i])=>Chart.getChart('stat-'+id).data.datasets[i].data""", [name, index])


def check_charts():
    click('tab:charts')
    check(stat_total(), n)
    check(chart(), [counts[y] for y in sorted(counts)])
    check(p.locator('#stats canvas:visible').count(), 6)
    check(p.locator('#stats canvas[role=img][aria-label]:visible').count(), 6)
    shot('after-charts')
    p.click('#stat-archive summary')
    p.wait_for_selector('#stat-extremes table')
    check(p.locator('#stats canvas:visible').count(), 9)
    choose('stat-season-county', 'GL')
    check(len(chart('season')), 36)
    for name in ['annual', 'monthly', 'daynight', 'product', 'power', 'chronology',
                 'season', 'hist', 'confidence']:
        download(f'[data-png="{name}"]', 'chart-' + name)
    rows = download('[data-csv="annual"]', 'series', 'csv')
    check([int(r[1]) for r in rows[1:]], [counts[y] for y in sorted(counts)])
    choose('stat-mode', 'cumulative')
    check(chart()[-1], n)
    choose('stat-mode', 'rolling')
    check(chart()[:3], [None, None, sum(counts[y] for y in sorted(counts)[:3]) / 3])
    p.locator('details').filter(has=p.locator('#st-data-annual')).locator('summary').first.click()
    p.click('#st-data-annual [data-sort="0"]')
    p.click('#st-data-annual [data-sort="0"]')
    check(p.inner_text('#st-data-annual tbody th'), str(max(counts)))
    p.click('[data-year="2019"]')
    check(stat_total(), counts[2019])
    choose('stats-source', 'SNPP')
    check(stat_total(), next(r['SNPP'] for r in d['by_year_src'] if r['YEAR'] == 2019))
    choose('stats-source', 'N')
    night = next(r['N'] for r in d['daynight'] if r['YEAR'] == 2019)
    check(stat_total(), night)
    p.reload()
    ready()
    check(stat_total(), night)
    visit('?tab=charts&yf=2000&yt=2000&src=NOAA21')
    check(stat_total(), None)
    visit('?tab=charts&layer=heat&tmode=year&y=2000&yf=2019&yt=2020')
    check(stat_total(), counts[2019] + counts[2020])
    visit('?tab=charts&layer=heat&j1=GL&uat=75098')
    check(stat_total(), units['75098'])
    p.reload()
    ready()
    check(stat_total(), units['75098'])
    visit('?tab=charts&j1=GL&j2=DJ')
    check(stat_total(), counties['GL'] + counties['DJ'])
    check(p.locator('#stat-territories tbody tr').count(), 2)
    check(sum(v or 0 for v in chart('lines')) + sum(v or 0 for v in chart('lines', 1)), stat_total())
    visit('?tab=charts&j1=GL&j2=GL')
    check(stat_total(), counties['GL'])
    visit('?tab=charts&j1=DJ')
    values = [q for q in d['judet_year'] if q['JUDET_CODE'] == 'DJ']
    slope = linear_regression([q['YEAR'] for q in values], [q['count'] for q in values]).slope
    assert abs(total('.st-kpis > :last-child strong') - slope) < .00501
    visit('?tab=charts&yf=2024&yt=2025&bfrom=2024&bto=2025')
    choose('stat-mode', 'anomaly')
    mean = (counts[2024] + counts[2025]) / 2
    check(chart(), [counts[2024] - mean, counts[2025] - mean])
    visit('?tab=charts&tmode=year&y=2025&bfrom=2024&bto=2024')
    diff = counts[2025] - counts[2024]
    check(total('#stat-comparison tbody tr:first-child td:nth-child(4)'), diff)
    assert abs(total('#stat-comparison tbody tr:first-child td:last-child') - 100 * diff / counts[2024]) < .00501
    visit('?tab=charts&tmode=year&y=2000&bfrom=2024&bto=2024')
    check(total('#stat-comparison tbody tr:first-child td:nth-child(4)'), None)
    assert p.locator('#stat-mode [value="anomaly"]').evaluate('o=>o.disabled')
    print('Charts, table, historical filters and comparisons passed')


def validate_layers():
    """Exercise all styles against the published columns, including annual gaps."""
    tested = blocked = 0
    for layer in ['heat', 'choro', 'points', 'grid', 'uat']:
        visit(f'?layer={layer}&metric=count&tmode=all')
        for year in [None, 2000, 2019, max(counts)]:
            if year:
                click('year:' + str(year))
            rows = {
                'choro': d['judet_year' if year else 'by_judet'],
                'uat': u['uat_year' if year else 'by_uat'],
            }.get(layer, d['grid_time' if year else 'grid'])
            rows = [r for r in rows if not year or r['YEAR'] == year]
            check(total(), counts[year] if year else n)
            click('style')
            for metric in ['count', 'frp_max', 'frp_sum', 'frp_mean', 'density']:
                if metric == 'density':
                    valid = layer in ('choro', 'uat')
                else:
                    valid = all(r.get(metric) is not None for r in rows)
                check(p.locator(f'#metric option[value="{metric}"]').evaluate('o=>o.disabled'), not valid)
                if not valid:
                    blocked += 1
                    continue
                choose('metric', metric)
                click('style-apply')
                ready()
                check(query('metric'), metric)
                values = [r[metric] for r in rows] if metric != 'density' else [
                    100 * r['count'] / areas[layer][r.get('JUDET_CODE', r.get('UAT_SIRUTA'))]
                    for r in rows
                ]
                expected = {'uat': len(shapes), 'choro': len(counties)}.get(
                    layer, sum(1 for v in values if layer != 'heat' or v > 0))
                check(layer_sizes(), {layer: expected})
                if layer != 'heat':
                    assert abs(total('#legend .ticks span:last-child') - max(values)) <= .005001
                tested += 1
                click('style')
            p.keyboard.press('Escape')
            if year is None and layer in ('uat', 'choro', 'heat'):
                export_map(layer)
    print('Rendered', tested, 'Blocked', blocked, 'Heap MB', p.evaluate('performance.memory.usedJSHeapSize/1e6'))


def check_navigation():
    visit('?layer=heat&metric=count&tmode=all&yf=2019&yt=2020')
    check(layer_sizes(), {'heat': len(d['grid'])})
    check(total(), n)
    visit('?tab=map&layer=foo&tmode=bad&metric=oops&y=-1')
    check(layer_sizes(), {'choro': len(counties)})
    check(query('metric'), 'count')
    check(total(), n)
    click('layer')
    click('layer-set:uat')
    ready()
    click('layer')
    choose('ujud', 'GL')
    click('year:2019')
    check(query('ujud'), 'GL')
    visit('?layer=uat&tmode=year&y=2019&ujud=GL')
    p.reload()
    ready()
    check(query('ujud'), 'GL')
    check(query('y'), '2019')
    check(layer_sizes(), {'uat': sum(f['properties']['cc'] == 'GL' for f in shapes)})
    p.locator('.rank ol button').first.click()
    assert 'SIRUTA' in p.inner_text('.summary')
    p.evaluate("void mapLayers().uat[0].fire('click')")
    assert 'SIRUTA' in p.inner_text('.summary')
    click('speed')
    choose('speed', 450)
    click('play')
    p.wait_for_function("new URLSearchParams(location.search).get('y')!=='2019'")
    click('play')
    click('in')
    click('out')
    p.evaluate('void mapsForTest[0].panBy([10,10],{animate:false})')
    click('fit')
    visit('?layer=uat&tmode=year&y=2000&metric=frp_sum')
    check(query('metric'), 'frp_sum')
    check(p.evaluate("mapLayers().uat.filter(l=>l.options.fillColor!=='#949ca6').length"),
          sum(r['YEAR'] == 2000 for r in u['uat_year']))
    visit('?layer=choro')
    p.locator('.rank ol button').first.click()
    assert 'Rang 1 /' in p.inner_text('.summary')
    check(total(), max(counties.values()))
    click('clear')
    check(total(), n)
    click('table')
    check(p.locator('#ranking tbody tr').count(), len(counties))
    click('sort:count')
    check(total('#ranking tbody tr:first-child td:nth-child(4)'), min(counties.values()))
    p.fill('#query','galati')
    check(p.locator('#ranking tbody tr').count(), 1)
    check(int(download('[data-a="table-csv"]','ranking','csv')[1][4]), counties['GL'])
    p.keyboard.press('Escape')
    click('period')
    choose('from', 2025)
    choose('to', 2024)
    click('period-apply')
    assert p.inner_text('#feedback')
    choose('from', 2023)
    click('period-apply')
    check(total(), counts[2023] + counts[2024])
    click('all')
    click('style')
    choose('method','manual')
    p.fill('#breaks','500 200')
    click('style-apply')
    assert p.inner_text('#feedback')
    choose('method','quantile')
    choose('classes', 3)
    click('style-apply')
    check(p.locator('#legend .ramp i').count(), 3)
    click('style')
    choose('method','equal')
    click('style-apply')
    check(query('method'),'equal')
    click('expand')
    assert not p.is_visible('#profile')
    click('expand')
    p.keyboard.press('/')
    p.fill('#search', 'galati')
    click('found:uat:75098')
    check(total(), units['75098'])
    check(query('ids'), '75098')
    click('share')
    check(p.input_value('#permalink'), p.url)
    p.keyboard.press('Escape')
    click('export')
    selected = download('[data-a="csv"]', 'selection', 'csv')
    check(len(selected), 2)
    check(int(selected[1][4]), units['75098'])
    initial_zoom = p.evaluate('mapsForTest[0].getZoom()')
    p.reload()
    ready()
    check(total(), units['75098'])
    check(p.evaluate('mapsForTest[0].getZoom()'), initial_zoom)
    click('multi')
    second = next(v for v in units if v != '75098')
    p.evaluate("id=>{mapLayers().uat.find(l=>l.feature.properties.siruta===id).fire('click');}", second)
    check(total(), units['75098'] + units[second])
    click('tab:charts')
    check(stat_total(), units['75098'] + units[second])
    check(p.locator('#stat-territories tbody tr').count(), 2)
    click('tab:map')
    check(total(), units['75098'] + units[second])
    click('remove:' + second)
    check(total(), units['75098'])
    visit('?layer=choro&yf=2024&yt=2025&method=manual&breaks=100,500,1000&alpha=0.5&labels=0')
    check(total(), counts[2024] + counts[2025])
    check(p.locator('#legend .ramp i').count(), 4)
    check(p.locator('#map .county-label').count(), 0)
    check(p.evaluate('mapLayers().choro[0].options.fillOpacity'), .5)
    click('box')
    p.evaluate("""() => {
        mapsForTest[0].fire('click',{latlng:L.latLng(43.1,19.5)});
        mapsForTest[0].fire('click',{latlng:L.latLng(49,31)});
    }""")
    check(set(query('ids').split(',')), set(counties))
    visit()
    click('compare')
    for key, year in [('from', 2025), ('to', 2025), ('bfrom', 2024), ('bto', 2024)]:
        choose(key, year)
    click('period-apply')
    check(p.locator('#maps.dual #map-b:visible').count(), 1)
    check(p.evaluate("mapLayers(1).choro.length"), len(counties))
    click('in')
    p.evaluate('void mapsForTest[1].panBy([15,10],{animate:false})')
    assert p.evaluate("""() => {
        const [a,b]=mapsForTest;
        return a.getZoom()===b.getZoom() && a.getCenter().distanceTo(b.getCenter())<10;
    }""")
    shot('after-compare')
    export_map('compare')
    visit('?layer=choro&tmode=year&y=2025&bfrom=2024&bto=2024&mode=delta')
    assert 'A − B' in p.inner_text('#legend')
    check(p.locator('#map-b:visible').count(), 0)
    visit('?layer=choro&tmode=year&y=2000&bfrom=2024&bto=2024&mode=delta')
    check(p.locator('#maps.dual #map-b:visible').count(), 1)
    assert 'nevalidată' in p.inner_text('#profile')
    print('Search, selection, zoom, playback, URL, comparison and styling passed')


def dates(a, b):
    p.fill('#live-date-from', a)
    p.fill('#live-date-to', b)
    click('dates')


def check_live():
    from datetime import date, timedelta
    click('tab:live')
    end = recent['generated'][:10]
    start = str(date.fromisoformat(end) - timedelta(days=recent['days_covered'] - 1))
    points = [q for q in recent['points'] if start <= q['date'] <= end and not q.get('unassigned')]
    check(total('#lk-count'), len(points))
    check(p.evaluate('mapLayers().points.length'), len(points))
    shot('after-live')
    export_map('live')
    for src in ['SNPP', 'MODIS', 'NOAA20', 'NOAA21', 'ALL']:
        choose('sensor', src)
        click('dates')
        check(total('#lk-count'), sum(src == 'ALL' or q['src'] == src for q in points))
    dates('2024-02-29', '2024-03-01')
    check(total('#lk-count'), None)
    check(layer_sizes(), {})
    assert '2024-02' in p.inner_text('#live-list')
    dates('2024-02-29', '2024-03-07')
    assert '1–7' in p.inner_text('#live-status')
    dates(end, end)
    today = [q for q in points if q['date'] == end]
    check(total('#lk-count'), len(today))
    if today:
        p.locator('.live-row').first.click()
        assert 'UTC' in p.inner_text('#live-detail-text')
        p.keyboard.press('Escape')
        assert abs(total('#lk-frp-mean') - sum(q['frp'] for q in today) / len(today)) <= .005001
    click('recent')
    check(total('#lk-count'), len(points))
    print('Recent records', len(points), 'from', start, 'to', end)


def check_mobile():
    for w, h in [(820, 1024), (390, 844), (320, 720)]:
        p.set_viewport_size(dict(width=w, height=h))
        visit()
        for tab in ['map', 'live', 'charts']:
            click('tab:' + tab)
            width()
            shot(('mobile-' if w == 390 else str(w) + '-') + tab)
            if tab == 'map':
                click('year:2019')
                check(total(), counts[2019])
                click('style')
                assert p.is_visible('#dialog #metric')
                p.keyboard.press('Escape')
                if w == 390:
                    export_map('mobile')
            if tab == 'charts':
                check(stat_total(), counts[2019])
                check(chart(), [counts[2019]])
            if tab == 'live':
                assert p.is_visible('#live-status')
    print('Tablet and mobile controls passed')


def simulated_failures():
    # Keep fixtures separate from verification of the deployed resources.
    if urlparse(url).hostname not in ('127.0.0.1', 'localhost'):
        return
    fixture = '**/recent_fires.js'
    def replace(data):
        p.route(fixture, lambda route: route.fulfill(
            content_type='application/javascript', body='window.__RECENT__=' + json.dumps(data) + ';'))
        visit('?tab=live')
        p.unroute(fixture)

    replace({**recent, 'feed_rows':dict(SNPP=0,NOAA20=7,NOAA21=12,MODIS=1)})
    assert 'Acoperire incertă' in p.inner_text('#live-status')
    assert 'SNPP' in p.inner_text('#live-status')
    assert p.is_visible('#profile a[href$="update_firms.yml"]')
    replace({**recent, 'count': 0, 'points': []})
    check(total('#lk-count'), 0)
    check(total('#lk-frp-mean'), None)
    replace({**recent, 'count': 1, 'points': []})
    assert 'Eroare' in p.inner_text('#live-status')
    check(total('#lk-count'), None)
    replace(None)
    assert 'Eroare' in p.inner_text('#live-status')
    check(total('#lk-count'), None)
    p.route('**/uat_stats.json', lambda route: route.fulfill(json={'total': -1}))
    p.goto(url + '?layer=uat')
    p.wait_for_selector('#loading [data-a=reload]')
    assert 'nesincronizate' in p.inner_text('#loading')
    p.unroute('**/uat_stats.json')
    click('reload')
    ready()
    check(total(), n)
    print('Simulated empty feed, missing feed, malformed count and out-of-sync UAT passed')


if __name__ == '__main__':
    with sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path=shutil.which('chromium') or shutil.which('google-chrome'))
        p = browser.new_page(viewport=dict(width=1440, height=960))
        p.set_default_timeout(25000)
        p.add_init_script(observer)
        p.on('pageerror', lambda e: errors.append(str(e)))
        p.on('console', lambda m: errors.append(m.text[:180]) if m.type == 'error' else None)
        p.on('response', lambda r: errors.append((r.status, r.url)) if r.status >= 400 else None)
        p.on('requestfailed', lambda r: errors.append((r.failure, r.url)))
        start_time = time.monotonic()
        visit()
        print('Load seconds', round(time.monotonic() - start_time, 3), 'Total', total())
        check(total(), n)
        check(layer_sizes(), {'choro': len(counties)})
        assert p.evaluate("document.querySelector('#map .relief').naturalWidth>0")
        width()
        shot('after-map')
        click('cite')
        doi = 'https://doi.org/10.5281/zenodo.25533771'
        check(p.locator('#dialog a').get_attribute('href'), doi)
        assert p.locator('#citation-text').input_value().endswith(doi)
        p.keyboard.press('Escape')
        click('help')
        assert p.is_visible('#dialog')
        p.keyboard.press('Escape')
        assert not p.is_visible('#dialog')
        click('theme')
        check(p.get_attribute('html', 'data-theme'), 'dark')
        p.reload()
        ready()
        check(p.get_attribute('html', 'data-theme'), 'dark')
        shot('after-dark')
        click('theme')
        check_charts()
        check_navigation()
        validate_layers()
        check_live()
        check_mobile()
        simulated_failures()
        print('Errors', errors[:8])
        assert not errors
        browser.close()
