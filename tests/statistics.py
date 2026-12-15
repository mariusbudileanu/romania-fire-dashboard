"""Compare the production JS with separate Python calculations on the same aggregates."""
import csv, json, os, shutil
from pathlib import Path
from collections import Counter
from itertools import combinations_with_replacement
from playwright.sync_api import sync_playwright

d,u,j=[json.loads(Path(p+'.json').read_text()) for p in ('fires_data','uat_stats','judete_timeseries')]
a={r['YEAR']:r['D']+r['N'] for r in d['daynight']}
years=sorted(a)
src={r['YEAR']:r for r in d['by_year_src']}
dn={r['YEAR']:r for r in d['daynight']}
annual={r['year']:r for r in d['frp_year']}
series=['ALL','MODIS','SNPP','NOAA20','NOAA21','D','N']
first={s:min(y for y in years if src[y][s]>0) for s in series[1:5]}
results=[]
def compare(name,got,want,tol=0):
    diff=None if got is None or want is None else got-want
    ok=(got==want if diff is None else abs(diff)<=tol)
    results.append([name,got,want,diff,'rotunjire' if diff and ok else 'aceleași agregate' if ok else 'investigație', 'OK' if ok else 'FAIL'])
    if not ok: raise AssertionError(results[-1])

def monthly(lo,hi):
    months=Counter()
    for r in d['heatmap']:
        if lo<=r['YEAR']<=hi:months[r['MONTH']]+=r['count']
    return [months.get(i) for i in range(1,13)]

def check_intervals(p):
    cases=[[lo,hi,s] for lo,hi in combinations_with_replacement(years,2) for s in series]
    actual=p.evaluate("""cases=>cases.map(([yf,yt,s])=>{
        F={yf,yt,src:s.length>1?s:'ALL',dn:s.length===1?s:'ALL'};
        const {total,peak,month,monthly,frp,night}=summary();
        return [total,peak?.year,peak?.count,month,monthly,frp.frp_max,frp.frp_mean,night];
    })""",cases)
    for (lo,hi,s),row in zip(cases,actual,strict=True):
        label=f'{lo}-{hi} {s}'
        values={y:(a[y] if s=='ALL' else dn[y][s] if len(s)==1 else src[y][s])
                for y in years if lo<=y<=hi and y>=first.get(s,0)}
        total=sum(values.values()) if values else None
        peak=max(values,key=values.get) if total else None
        compare(label+' n',row[0],total)
        compare(label+' an maxim',row[1],peak)
        compare(label+' n maxim',row[2],values.get(peak))
        if s!='ALL':
            assert row[3:]==[None,[],None,None,None]
            continue
        months=monthly(lo,hi)
        check=[x or 0 for x in months]
        compare(label+' luna maxim index',row[3],check.index(max(check)))
        for i,v in enumerate(months):compare(label+f' luna {i+1}',row[4][i],v)
        compare(label+' FRP max',row[5],max(annual[y]['frp_max'] for y in values),1e-8)
        mean=None
        if lo==years[0] and hi==years[-1]:
            mean=sum(r['frp_sum'] for r in u['by_uat'])/total
        elif all('frp_sum' in annual[y] for y in values):
            mean=sum(annual[y]['frp_sum'] for y in values)/total
        compare(label+' FRP mediu',row[6],mean,1e-8)
        compare(label+' noapte %',row[7],100*sum(dn[y]['N'] for y in values)/total,1e-8)
    print(len(cases),'interval/series selections')

def check_areas(p):
    p.evaluate('async()=>{await loadUATData()}')
    totals=Counter()
    for r in u['uat_year']:totals[r['UAT_CC']]+=r['count']
    pairs=list(combinations_with_replacement(sorted(totals),2))
    got=p.evaluate("""pairs=>{
        F={yf:years[0],yt:years.at(-1),src:'ALL',dn:'ALL'};
        return pairs.map(([x,y])=>{
            SEL_JUD1=x;SEL_JUD2=x===y?'':y;
            const z=summary();return [z.total,z.peak.year,z.peak.count,z.month,z.frp.frp_max,z.frp.frp_mean];
        });
    }""",pairs)
    for (x,y),vals in zip(pairs,got,strict=True):
        codes={x,y}
        yearly=Counter()
        months=Counter()
        rows=[r for r in u['by_uat'] if r['UAT_CC'] in codes]
        for r in d['judet_year']:
            if r['JUDET_CODE'] in codes:yearly[r['YEAR']]+=r['count']
        for r in j['by_jud_month']:
            if r['JUDET_CODE'] in codes:months[r['MONTH']]+=r['count']
        count=sum(totals[c] for c in codes)
        want=[count,max(sorted(yearly),key=yearly.get),max(yearly.values()),
              max(sorted(months),key=months.get)-1,max(r['frp_max'] for r in rows),sum(r['frp_sum'] for r in rows)/count]
        for i,k in enumerate(['n','an','max','luna index','FRP max','FRP mediu']):
            compare(f'{x}+{y} {k}',vals[i],want[i],1e-8 if i>=4 else 0)
    print(len(pairs),'single counties and pairs')
    p.evaluate("SEL_JUD1=SEL_JUD2=''")
    stats=Counter()
    for r in u['uat_year']:stats[r['UAT_SIRUTA']]+=r['count']
    data=p.evaluate("""()=>UAT_STATS.by_uat.map(r=>{
        SEL_JUD1=r.UAT_CC;SEL_UAT=r.UAT_SIRUTA;
        const z=summary();
        return [r.UAT_SIRUTA,z.total,z.frp.frp_mean,z.frp.frp_max];
    })""")
    lookup={r['UAT_SIRUTA']:r for r in u['by_uat']}
    for code,n,mean,mx in data:
        compare('UAT '+code,n,stats[code])
        compare('UAT '+code+' FRP mediu',mean,lookup[code]['frp_sum']/stats[code],1e-8)
        compare('UAT '+code+' FRP max',mx,lookup[code]['frp_max'],1e-8)
    print(len(data),'UAT summaries')

def check_maps(p):
    scenarios=p.evaluate("""()=>{
      const tests=[];
      for(const y of [null,...years]){
        TMODE=y?'year':'all';if(y)el('yslider').value=y;
        for(ALAYER of Object.keys(layers)){
          const data=ALAYER==='uat'?getUatDataFiltered(''):ALAYER==='choro'?getJudetData():getGridData();
          for(const m of Object.keys(MLABELS)){
            if(!data.every(r=>Number.isFinite(r[m])))continue;
            const v=data.map(r=>mVal(r,m));
            const order=ranked(m).slice(0,10).map(r=>[r.UAT_SIRUTA||r.JUDET_CODE,r[m]]);
            tests.push([y,ALAYER,m,Math.min(...v),Math.max(...v),v.reduce((x,y)=>x+y,0)/v.length,order]);
          }
        }
      }return tests;
    }""")
    count=0
    for y in [None]+years:
        table=lambda seq:[r for r in seq if not y or r['YEAR']==y]
        ua=table(u['uat_year' if y else 'by_uat'])
        co=table(d['judet_year' if y else 'by_judet'])
        gr=table(d['grid_time' if y else 'grid'])
        for layer,rows in [('heat',gr),('grid',gr),('points',gr),('choro',co),('uat',ua)]:
            for m in ['count','frp_max','frp_sum','frp_mean']:
                if not all(m in r for r in rows):continue
                count+=1
                item=next(r for r in scenarios if r[:3]==[y,layer,m])
                vals=[r[m] for r in rows]
                label=f'{y} {layer} {m}'
                for i,(stat,want) in enumerate([('min',min(vals)),('max',max(vals)),('media unităților',sum(vals)/len(vals))]):
                    compare(label+' '+stat,item[i+3],want,0 if m=='count' and i<2 else 1e-7)
                order=sorted([r for r in (ua if layer=='uat' else co) if m in r],key=lambda r:-r[m])[:10]
                assert len(item[-1])==len(order)
                for pos,(r,(code,value)) in enumerate(zip(order,item[-1]),1):
                    assert code==r.get('JUDET_CODE',r.get('UAT_SIRUTA'))
                    compare(label+f' #{pos} {code}',value,r[m])
    assert len(scenarios)==count
    print(count,'valid map scenarios of',20*(1+len(years)))

with sync_playwright() as pw:
    b=pw.chromium.launch(executable_path=shutil.which('chromium'))
    p=b.new_page()
    p.goto(os.getenv('BASE_URL','http://127.0.0.1:8765/'))
    p.wait_for_function('ready')
    check_intervals(p)
    check_areas(p)
    check_maps(p)
    b.close()
print(len(results),'comparisons')
dest=Path(os.environ.get('MATRIX','test-results/matrix.csv'))
dest.parent.mkdir(exist_ok=True,parents=True)
with dest.open('w',newline='') as f:
    w=csv.writer(f,lineterminator='\n')
    w.writerow(['Indicator','Valoare afișată','Valoare recalculată','Diferență','Cauză','Verdict'])
    w.writerows(results)
