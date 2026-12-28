"""Check the CORINE selection, URLs, download and small screens."""
from playwright.sync_api import sync_playwright
import csv,os,shutil

with sync_playwright() as pw:
    browser=pw.chromium.launch(executable_path=shutil.which('chromium') or shutil.which('google-chrome'))
    page=browser.new_page(viewport=dict(width=1440,height=1000))
    errors=[]
    page.on('pageerror',lambda e:errors.append(str(e)))
    page.goto(os.getenv('BASE_URL','http://127.0.0.1:18828/')+'land.html')
    page.wait_for_selector('#rows tr',timeout=60000)
    def total():
        return int(page.locator('#totals b').first.inner_text().replace('.',''))
    assert total()==24776 and page.locator('#rows tr').count()==37
    assert page.locator('#county option').count()==43
    page.select_option('#group','2')
    assert total()==22190
    page.select_option('#kind','211')
    assert total()==18668
    with page.expect_download() as job:
        page.click('#csv')
    rows=list(csv.DictReader(job.value.path().open(encoding='utf-8-sig')))
    assert len(rows)==18668 and all(r['clasa_ro']=='Terenuri arabile neirigate' and r['utc'].startswith('2018-') for r in rows)
    page.select_option('#group','3')
    assert page.input_value('#kind')=='' and total()==1342
    page.click('#reset')
    page.select_option('#county','TL')
    assert total()==452
    page.reload()
    page.wait_for_selector('#rows tr')
    assert total()==452 and page.input_value('#county')=='TL'
    page.select_option('#sat','N')
    assert 0<total()<452
    for width in [390,320]:
        page.set_viewport_size(dict(width=width,height=820))
        assert page.evaluate('document.documentElement.scrollWidth<=innerWidth'),width
    page.click('#reset')
    page.select_option('#kind','323')
    assert total()==0 and page.is_disabled('#csv')
    assert not errors,errors
    print('CORINE 2018, 37 classes, filters, URLs, CSV and screen sizes passed')
    browser.close()
