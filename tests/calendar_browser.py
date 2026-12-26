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
    p.select_option('#first','2024')
    p.select_option('#last','2024')
    assert p.locator('#months button').count()==366
    p.select_option('#county','GL')
    p.select_option('#product','NOAA21')
    p.select_option('#zone','Europe/Bucharest')
    import datetime as dt
    expected=sum(n for k,z,t,n in data['rows'] if t//4==data['counties'].index('GL') and t%4==3 and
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
    assert not errors,errors
    print('Calendar, grid, local dates, county, sensor, day, link and downloads passed',expected)
    browser.close()
