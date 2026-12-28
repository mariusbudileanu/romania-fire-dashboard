"""Check the menu geometry and Home navigation across standalone pages."""
import os
import shutil
from playwright.sync_api import sync_playwright

base = os.environ.get('BASE_URL', 'http://127.0.0.1:18829/')
with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=shutil.which('chromium') or shutil.which('google-chrome'))
    page = browser.new_page()
    positions = {}
    for name in ['map', 'events', 'land', 'calendar']:
        page.goto(base + ('' if name == 'map' else name + '.html'))
        page.wait_for_selector('#header nav [aria-current]')
        page.evaluate('document.fonts.ready')
        for width in [2000,1651,1536,1280,1221,1120,1040,920,871,870,650,581,540,471,390,320]:
            page.set_viewport_size(dict(width=width,height=820))
            rects = page.locator('#header :is(.brand, .navlink)').evaluate_all("""els => els.map(el => {
                const r = el.getBoundingClientRect();
                return [r.x, r.y, r.width, r.height].map(Math.round)
            })""")
            assert len(rects) == 7 and all(x+w <= width+1 for x,y,w,h in rects), (name,width,rects)
            assert positions.setdefault(width,rects) == rects, (name,width,positions[width],rects)
        print(name, 'OK')
        if name != 'map':
            page.click('#header .brand img')
            page.wait_for_selector('#header [data-a="tab:map"][aria-current]')
    browser.close()
