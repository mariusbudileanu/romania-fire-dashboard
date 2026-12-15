"""Public or local end-to-end checks. Run from repository root with a server."""
from playwright.sync_api import sync_playwright
from pathlib import Path
import json, os, shutil, time
from PIL import Image

url=os.getenv('BASE_URL','http://127.0.0.1:8765/')
out=Path(os.getenv('CAPTURES','test-results'))
out.mkdir(exist_ok=True,parents=True)
d=json.loads(Path('fires_data.json').read_text())
u=json.loads(Path('uat_stats.json').read_text())
recent=json.loads(Path('recent_fires.js').read_text().split('=',1)[1].rstrip(';'))
counts={r['YEAR']:r['D']+r['N'] for r in d['daynight']}
n=sum(counts.values())
errors=[]
def check(got,expected):
    assert got==expected,(got,expected)
def total():
    return int(p.inner_text('#k-tot').replace('.',''))
def shot(name):
    p.screenshot(path=out/(name+'.png'))
def width():
    w=p.evaluate('document.documentElement.scrollWidth-innerWidth')
    if w>1:
        print(p.evaluate('''[...document.querySelectorAll('body *')].filter(e=>e.getBoundingClientRect().right>innerWidth+1&&e.clientWidth&&!e.closest('.leaflet-container,table')).slice(0,8).map(e=>[e.id,e.className,e.clientWidth])'''))
    assert w<=1,w
def download(sel,name):
    with p.expect_download() as dl:
        p.locator(sel).click()
    dest=out/(name+'.png')
    dl.value.save_as(dest)
    with Image.open(dest) as im:
        assert im.format=='PNG' and len(im.getcolors(1000000) or [])>10
        if name.startswith('export'):
            assert im.height>400 and len(im.crop((0,70,im.width,im.height-100)).getcolors(1000000) or [])>100
def choose(id,v):
    p.select_option('#'+id,str(v))
def dates(a,b):
    p.fill('#live-date-from',a)
    p.fill('#live-date-to',b)
    p.click('.btn-load')

with sync_playwright() as pw:
    b=pw.chromium.launch(executable_path=shutil.which('chromium') or shutil.which('google-chrome'))
    p=b.new_page(viewport=dict(width=1440,height=960))
    p.set_default_timeout(12000)
    p.on('pageerror',lambda e: errors.append(str(e)))
    p.on('console',lambda m:errors.append(m.text[:180]) if m.type=='error' else None)
    p.on('response',lambda r:errors.append((r.status,r.url)) if r.status>=400 else None)
    p.on('requestfailed',lambda r:errors.append(r.url))
    start=time.monotonic()
    p.goto(url,wait_until='load')
    p.wait_for_function('ready')
    print('Load seconds',round(time.monotonic()-start,3),'Total',total())
    check(total(),n)
    check(p.evaluate('Object.keys(CC).length'),6)
    shot('after-charts')
    p.click('#btn-despre')
    p.keyboard.press('Escape')
    assert not p.is_visible('#modal-despre')
    for i,button in enumerate(p.locator('.card-actions button').all()):
        download('[onclick="'+button.get_attribute('onclick')+'"]','chart-'+str(i))
    choose('f-yf',2019)
    choose('f-yt',2019)
    check(total(),counts[2019])
    choose('f-src','SNPP')
    check(total(),next(r['SNPP'] for r in d['by_year_src'] if r['YEAR']==2019))
    choose('f-dn','N')
    check(total(),next(r['N'] for r in d['daynight'] if r['YEAR']==2019))
    p.reload()
    check(total(),next(r['N'] for r in d['daynight'] if r['YEAR']==2019))
    p.click('.btn-reset')
    choose('f-yt',2000)
    choose('f-src','NOAA21')
    check(p.inner_text('#k-tot'),'—')
    p.click('.btn-reset')
    choose('j-sel1','GL')
    p.wait_for_selector('#j-uat')
    choose('j-uat','75098')
    check(total(),next(r['count'] for r in u['by_uat'] if r['UAT_SIRUTA']=='75098'))
    p.reload()
    p.wait_for_function("ready&&SEL_UAT==='75098'")
    choose('j-sel2','DJ')
    check(total(),sum(r['count'] for r in u['by_uat'] if r['UAT_CC'] in ('GL','DJ')))
    choose('j-sel2','GL')
    check(p.input_value('#j-sel2'),'')
    p.click('.btn-clear-jud')
    check(total(),n)
    p.goto(url+'?layer=heat&metric=count&tmode=all')
    p.wait_for_function("ready&&HLAYER&&MAP.hasLayer(HLAYER)")
    check(p.locator('.tab.active').get_attribute('id'),'tab-map')
    shot('after-map')
    download('[onclick="exportMap()"]','export-heat')
    p.click('#lb-uat')
    p.click('#lb-choro')
    p.wait_for_function('!!UAT_STATS')
    assert p.evaluate('!!CLAYER&&!UALAYER')
    p.locator('.rrow').first.click()
    assert '#1/' in p.inner_text('#itext')
    p.click('#lb-uat')
    check(p.evaluate('UALAYER.getLayers().length'),3186)
    choose('uat-jud','GL')
    choose('m-time','year')
    p.locator('#yslider').fill('2019')
    p.reload()
    p.wait_for_function('ready&&!!UALAYER')
    check(p.input_value('#uat-jud'),'GL')
    check(p.inner_text('#syear'),'2019')
    p.locator('.rrow').first.click()
    assert 'SIRUTA' in p.inner_text('#itext')
    p.evaluate("void UALAYER.getLayers()[0].fire('click')")
    assert 'SIRUTA' in p.inner_text('.leaflet-popup')
    p.click('.leaflet-popup-close-button')
    choose('uat-jud','')
    choose('speedsel','350')
    p.click('#playbtn')
    p.wait_for_function('year()!==2019')
    p.click('#playbtn')
    p.click('.leaflet-control-zoom-in')
    p.click('.leaflet-control-zoom-out')
    p.evaluate('void MAP.panBy([10,10],{animate:false})')
    p.wait_for_function('!MAP._animatingZoom')
    p.evaluate('void MAP.fitBounds(country,{animate:false})')
    print('First interactive checks',errors[:4])
    # Verify both the actual rendered layer and metric fallback using the source schema.
    tested=blocked=0
    for layer in ['heat','choro','points','grid','uat']:
        p.click('#lb-'+layer)
        for y in [None,2000,2019,2026]:
            choose('m-time','all' if y is None else 'year')
            if y:p.locator('#yslider').fill(str(y))
            table={'choro':d['judet_year' if y else 'by_judet'],'uat':u['uat_year' if y else 'by_uat']}.get(layer,d['grid_time' if y else 'grid'])
            rows=[r for r in table if not y or r['YEAR']==y]
            for metric in ['count','frp_max','frp_sum','frp_mean']:
                valid=all(metric in r for r in rows)
                check(p.locator('#m-metric option[value='+metric+']').is_disabled(),not valid)
                if not valid:
                    blocked+=1
                    continue
                choose('m-metric',metric)
                result=p.evaluate('''() => {
                    const active=[HLAYER,CLAYER,GLAYER,UALAYER,PLAYER].filter(x=>x&&MAP.hasLayer(x));
                    const a=active[0];
                    return [active.length,getMetric(),a?.getLayers?.().length??a?._latlngs.length,el('leg-max').textContent];
                }''')
                expected={'uat':3186,'choro':42}.get(layer,len([r for r in rows if layer!='heat' or r[metric]>0]))
                check(result[:3],[1,metric,expected])
                if layer!='heat':
                    v=float(result[-1].split(' ')[0].replace('.','').replace(',','.'))
                    assert abs(v-max(r[metric] for r in rows))<=.005001
                tested+=1
        choose('m-time','all')
        choose('m-metric','count')
        if layer in ('uat','choro'):
            download('[onclick="exportMap()"]','export-'+layer)
    print('Rendered',tested,'Blocked',blocked,'Heap MB',p.evaluate('performance.memory.usedJSHeapSize/1e6'))
    p.click('#tab-live')
    for button in p.locator('.btn-today').all():button.click()
    dates('2024-02-29','2024-03-01')
    check(p.inner_text('#lk-count'),'—')
    assert '2024-02' in p.inner_text('#live-list')
    dates('2024-02-29','2024-03-07')
    assert '1–7' in p.inner_text('#live-status')
    end=recent['generated'][:10]
    dates(end,end)
    points=[q for q in recent['points'] if q['date']==end and not q.get('unassigned')]
    check(p.inner_text('#lk-count').replace('.',''),str(len(points)))
    if points:
        p.locator('.live-row').first.click()
        assert 'UTC' in p.inner_text('#live-detail-text')
        assert abs(float(p.inner_text('#lk-frp-mean'))-sum(q['frp'] for q in points)/len(points))<=.05001
    shot('after-live')
    p.set_viewport_size(dict(width=390,height=844))
    for tab in ['live','charts','map']:
        p.click('#tab-'+tab)
        if tab=='map':p.click('#lb-heat')
        shot('mobile-'+tab)
        width()
    p.goto(url+'?tab=map&layer=foo&tmode=bad&metric=oops&y=-1')
    check(p.evaluate('[ALAYER,TMODE,getMetric()]'),['heat','all','count'])
    p.wait_for_function('!!HLAYER')
    width()
    shot('mobile-map')
    p.click('#tab-charts')
    choose('j-sel1','DJ')
    p.wait_for_selector('#j-uat')
    observed=p.inner_text('#jud-trend-badge')
    ys=[q for q in d['judet_year'] if q['JUDET_CODE']=='DJ']
    from statistics import linear_regression
    slope=linear_regression([q['YEAR'] for q in ys],[q['count'] for q in ys]).slope
    assert abs(float(observed.split(' · ')[1].split(' ')[0].replace(',','.'))-slope)<.00501
    print('Errors',errors[:8])
    assert not errors
    b.close()
