import os,shutil,csv,json,tempfile
from pathlib import Path
from playwright.sync_api import sync_playwright
base=os.getenv('BASE_URL','http://127.0.0.1:8793/')
data=json.loads(Path('daily.json').read_text())
errors=[]
with sync_playwright() as pw,tempfile.TemporaryDirectory() as tmp:
    browser=pw.chromium.launch(executable_path=shutil.which('chromium') or shutil.which('google-chrome'))
    p=browser.new_page(viewport=dict(width=1440,height=960))
    p.on('pageerror',lambda e:errors.append(str(e)))
    p.goto(base+'calendar.html')
    p.wait_for_selector('#months button')
    def total():
        return int(p.locator('#totals b').first.inner_text().replace('.',''))
    assert total()==data['total']
    p.select_option('#year','2006')
    assert p.input_value('#first')==p.input_value('#last')=='2006'
    assert p.inner_text('#period')=='01.01.2006 – 31.12.2006 · UTC'
    assert total()==5387 and p.locator('#totals b').nth(1).inner_text()=='217'
    p.reload()
    p.wait_for_selector('#months button')
    assert total()==5387
    p.locator('#months button[style*="background"]').first.click()
    assert p.is_visible('#clearDay')
    p.select_option('#year','2008')
    assert not p.is_visible('#clearDay') and '01.01.2008' in p.inner_text('#period')
    p.select_option('#first','2006')
    assert '01.01.2006 – 31.12.2008' in p.inner_text('#period')
    p.select_option('#first','2024')
    p.select_option('#last','2024')
    assert p.locator('#months button').count()==366
    p.select_option('#county','GL')
    p.select_option('#product','NOAA21')
    p.select_option('#zone','Europe/Bucharest')
    import datetime as dt
    expected=sum(n for k,z,t,n,code in data['rows'] if t//4==data['counties'].index('GL') and t%4==3 and
                 (dt.date(2000,1,1)+dt.timedelta(days=(k+1)//2)).year==2024)
    assert total()==expected>0
    def export(button):
        with p.expect_download() as job:p.click('#'+button)
        path=Path(tmp)/button
        job.value.save_as(path)
        if button=='geojson':return json.loads(path.read_text())['features']
        return list(csv.DictReader(path.open(encoding='utf-8-sig')))
    daily=export('daysCSV')
    assert len(daily)==366 and sum(int(r['detections'] or 0) for r in daily)==expected
    grid=export('gridCSV')
    features=export('geojson')
    assert len(grid)==len(features) and sum(r['properties']['detections'] for r in features)==expected
    assert features[0]['geometry']['coordinates'][0][0]==features[0]['geometry']['coordinates'][0][-1]
    p.select_option('#metric','streak')
    p.locator('#rank button').first.click()
    assert p.is_visible('#clearCell')
    p.locator('#months button[style*="background"]').first.click()
    assert p.is_visible('#clearDay') and total()>0
    share=p.url
    p.reload()
    p.wait_for_selector('#clearDay')
    assert p.url==share and p.is_visible('#clearCell')
    p.click('#clearDay')
    p.click('#clearCell')
    assert total()==expected
    p.select_option('#first','2000')
    p.select_option('#last','2000')
    assert total()==0 and not p.locator('#rank button').count()
    for w in [1440,1225,1050,900,768,390,320]:
        p.set_viewport_size(dict(width=w,height=850))
        assert p.evaluate('document.documentElement.scrollWidth<=innerWidth'),w
    p.set_viewport_size(dict(width=1440,height=960))
    p.click('#reset')
    p.wait_for_selector('#months button')
    p.select_option('#source','2')
    p.select_option('#light','N')
    assert total()==sum(r[3] for r in data['rows'] if r[4]%10==8)
    p.click('#study')
    p.wait_for_selector('#hot button')
    p.locator('#hot button').first.click()
    p.wait_for_selector('#sourcemap .leaflet-popup')
    assert sum(r['recurrent']=='true' for r in export('sourceCSV'))==15
    seasonal=export('seasonCSV')
    assert len(seasonal)==732 and seasonal[59]['years_available']=='3'
    assert sum(int(r['detections']) for r in seasonal[:366])==160888
    trends=export('trendCSV')
    assert len(trends)==7896 and min(float(r['q_bh']) for r in trends)>.05
    p.select_option('#area','GL')
    p.select_option('#versus','CJ')
    p.select_option('#sat','4')
    assert p.is_disabled('#trendCSV') and p.is_hidden('#trendmap')
    p.locator('#heat button').first.click()
    assert '01.01' in p.inner_text('#reading')
    share=p.url
    p.reload()
    p.wait_for_selector('#research')
    assert p.url==share and p.input_value('#area')=='GL' and p.input_value('#sat')=='4'
    p.select_option('#sat','1')
    assert p.is_visible('#trendmap')
    for w in [1440,768,390,320]:
        p.set_viewport_size(dict(width=w,height=850))
        assert p.evaluate('document.documentElement.scrollWidth<=innerWidth'),w
    p.click('#regular')
    p.wait_for_selector('#gridmap')
    assert not errors,errors
    print('Calendar, grid, local dates, county, sensor, day, link and downloads passed',expected)
    browser.close()
