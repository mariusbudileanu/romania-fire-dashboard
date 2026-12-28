from playwright.sync_api import sync_playwright
from pathlib import Path
import os,shutil,csv
with sync_playwright() as pw:
 b=pw.chromium.launch(executable_path=shutil.which('chromium') or shutil.which('google-chrome'))
 p=b.new_page(viewport=dict(width=1360,height=950))
 errors=[]
 p.on('pageerror',lambda e:(print(e),errors.append(str(e))))
 p.goto(os.getenv('BASE_URL','http://127.0.0.1:18826/')+'events.html?event=FA2025-375896')
 p.wait_for_selector('#list button',timeout=60000)
 p.wait_for_selector('#points')
 assert p.locator('#plot circle').count()==26
 p.select_option('#shape','both')
 assert p.evaluate("document.querySelector('#shape').value")=='both'
 p.click('#play')
 p.click('#play')
 assert p.inner_text('#play')=='Redă'
 p.select_option('#speed','200')
 p.click('#whole')
 p.select_option('#stat','mean')
 p.locator('#plot circle').first.click(force=True)
 assert 'cumulate' in p.inner_text('#moment')
 p.select_option('#radius',index=0)
 p.select_option('#gap',index=0)
 assert '18 componente · 5 izolate · 472' in p.inner_text('#summary')
 p.select_option('#radius',index=2)
 p.select_option('#gap',index=2)
 assert '733 detecții' in p.inner_text('#summary')
 p.click('#whole')
 p.click('[data-id="FA2022-316808"]')
 p.select_option('#gap',index=2)
 p.select_option('#radius',index=2)
 assert '44 detecții · 0 adăugate' in p.inner_text('#summary')
 with p.expect_download() as job:p.click('#points')
 assert len(list(csv.DictReader(job.value.path().open(encoding='utf-8-sig'))))==44
 for w in [390,320]:
  p.set_viewport_size(dict(width=w,height=820))
  assert p.evaluate('document.documentElement.scrollWidth<=innerWidth'),w
 p.click('#back')
 p.click('#reset')
 p.select_option('#mode','one')
 p.locator('#list button').first.click()
 assert p.is_disabled('#play')
 p.click('#studyTab')
 assert p.locator('#matrix tr').count()==20
 assert not errors,errors
 print('Events OK')
 b.close()
