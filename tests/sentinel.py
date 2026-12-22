"""Local browser smoke test with synthetic rows only."""
import os
import shutil
from playwright.sync_api import sync_playwright


with sync_playwright() as pw:
    browser=pw.chromium.launch(executable_path=shutil.which('chromium'))
    p=browser.new_page(viewport={'width':390,'height':820})
    errors=[]
    p.on('pageerror',lambda e: errors.append(str(e)))
    p.goto(os.getenv('BASE_URL','http://127.0.0.1:8765/')+'sentinel.html')
    p.set_default_timeout(4000)
    header='utc,platform,lat,lon,frp_mw\n'
    rows='2025-02-01T10:00:00Z,S3A,45,26,4\n2025-02-02T10:00:00Z,S3B,46,25,8'
    def upload(body):
        p.set_input_files('#file',dict(name='trial.csv',mimeType='text/csv',buffer=body.encode()))
    upload(header+rows)
    p.get_by_text('2 detecții',exact=False).wait_for()
    assert 'mediană 6' in p.inner_text('#status')
    p.select_option('#sat','S3A')
    assert 'mediană 4' in p.inner_text('#status')
    with p.expect_download() as save:
        p.click('#save')
    p.set_input_files('#file',save.value.path())
    p.get_by_text('1 detecții',exact=False).wait_for()
    upload(header+rows.replace('02-02','02-31'))
    p.get_by_text('Valori nevalide',exact=False).wait_for()
    assert p.is_disabled('#save')
    assert p.evaluate('document.documentElement.scrollWidth<=innerWidth')
    assert not errors,errors
    browser.close()
    print('SLSTR import, selection, CSV roundtrip, rejection and mobile passed')
