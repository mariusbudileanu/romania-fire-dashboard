"""Compare the production JS with separate Python calculations on the same aggregates."""
import csv, json, os, shutil
from pathlib import Path
from collections import Counter
from itertools import combinations_with_replacement
from statistics import linear_regression

areas=json.loads(Path("areas.json").read_text())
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
        const {summary,deriveSeries}=window.validation;
        const z=summary('choro',[],yf,yt,s);
        const {peak,month,slope,rolling,cumulative}=deriveSeries(z,yf,yt);
        return [z.count,peak?.year,peak?.count,month,z.monthly??[],z.frp_max,z.frp_mean,z.night,
                slope,rolling,cumulative];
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
        slope=linear_regression(list(values),list(values.values())).slope if len(values)>=2 else None
        compare(label+' pantă',row[8],slope,1e-8)
        for i,y in enumerate(range(lo,hi+1)):
            triple=[values.get(t) for t in range(y-2,y+1)]
            rolling=sum(triple)/3 if None not in triple else None
            cumulative=sum(n for t,n in values.items() if t<=y) if y in values else None
            compare(label+f' medie mobilă {y}',row[9][i],rolling,1e-8)
            compare(label+f' cumulat {y}',row[10][i],cumulative)
        if s!='ALL':
            assert row[3:8]==[None,[],None,None,None]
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

def check_anomalies(p):
    """Rebuild eligibility and anomalies without using the JS coverage flags."""
    refs=list(combinations_with_replacement(years,2))
    actual=p.evaluate("""refs=>{
        const {summary,completeness,anomalies,years}=window.validation;
        const {signatures}=completeness(window.__FIRES__,'ALL');
        const {yearly}=summary('choro',[],years[0],years.at(-1));
        return refs.map(([lo,hi])=>anomalies(yearly,
          yearly.filter(r=>r.year>=lo&&r.year<=hi),signatures));
    }""",refs)
    closed=int(d['kpis']['last_update'][:4])
    sensors={}
    for y in years:
        months={r['MONTH'] for r in d['heatmap'] if r['YEAR']==y}
        if y<closed and months==set(range(1,13)):
            sensors[y]=frozenset(s for s in series[1:5] if src[y][s]>0)
    for (lo,hi),row in zip(refs,actual,strict=True):
        baseline=[y for y in years if lo<=y<=hi]
        signature=sensors.get(lo)
        allowed=bool(lo<hi and signature and all(sensors.get(y)==signature for y in baseline))
        label=f'referință {lo}-{hi}'
        compare(label+' eligibilă',int(row is not None),int(allowed))
        if not allowed:continue
        mean=sum(a[y] for y in baseline)/len(baseline)
        compare(label+' medie',row['mean'],mean,1e-8)
        for y,delta in zip(years,row['delta'],strict=True):
            compare(label+f' abatere {y}',delta,a[y]-mean if sensors.get(y)==signature else None,1e-8)
    print(len(refs),'anomaly reference periods')

def check_areas(p):
    totals=Counter()
    for r in u['uat_year']:totals[r['UAT_CC']]+=r['count']
    pairs=list(combinations_with_replacement(sorted(totals),2))
    got=p.evaluate("""pairs=>{
        const {summary,deriveSeries,years}=window.validation;
        return pairs.map(([x,y])=>{
            const z=summary('choro',[...new Set([x,y])],years[0],years.at(-1));
            const {peak,month}=deriveSeries(z,years[0],years.at(-1));
            return [z.count,peak.year,peak.count,month,z.frp_max,z.frp_mean];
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
    stats=Counter()
    for r in u['uat_year']:stats[r['UAT_SIRUTA']]+=r['count']
    data=p.evaluate("""()=>window.validation.uat.by_uat.map(r=>{
        const {summary,years}=window.validation;
        const z=summary('uat',[r.UAT_SIRUTA],years[0],years.at(-1));
        return [r.UAT_SIRUTA,z.count,z.frp_mean,z.frp_max];
    })""")
    lookup={r['UAT_SIRUTA']:r for r in u['by_uat']}
    assert len(data)==len(lookup)==len(stats)
    for code,n,mean,mx in data:
        compare('UAT '+code,n,stats[code])
        compare('UAT '+code+' FRP mediu',mean,lookup[code]['frp_sum']/stats[code],1e-8)
        compare('UAT '+code+' FRP max',mx,lookup[code]['frp_max'],1e-8)
    print(len(data),'UAT summaries')

def check_maps(p):
    scenarios=p.evaluate("""()=>{
      const {years,rows}=window.validation;
      const tests=[];
      for(const y of [null,...years]){
        const lo=y??years[0],hi=y??years.at(-1);
        const choro=rows('choro',lo,hi),uat=rows('uat',lo,hi),grid=rows('grid',lo,hi);
        for(const [layer,data] of Object.entries({choro,uat,grid,heat:grid,points:grid})){
          for(const m of ['count','frp_max','frp_sum','frp_mean','density']){
            if(!data.every(r=>Number.isFinite(r[m])))continue;
            const v=data.map(r=>r[m]);
            const order=(layer==='uat'?uat:choro).filter(r=>Number.isFinite(r[m]))
              .sort((a,b)=>b[m]-a[m]).slice(0,10).map(r=>[r.id,r[m]]);
            tests.push([y,layer,m,Math.min(...v),Math.max(...v),v.reduce((x,y)=>x+y,0)/v.length,order]);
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
        for name,group,key in [('uat',ua,'UAT_SIRUTA'),('choro',co,'JUDET_CODE')]:
            for r in group:
                area=areas[name].get(r[key])
                if area and area>0:r['density']=100*r['count']/area
        for layer,rows in [('heat',gr),('grid',gr),('points',gr),('choro',co),('uat',ua)]:
            for m in ['count','frp_max','frp_sum','frp_mean','density']:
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
    n=sum(row[2]=='density' for row in scenarios)
    print(count-n,'original map scenarios and',n,'density scenarios')

with sync_playwright() as pw:
    b=pw.chromium.launch(executable_path=shutil.which('chromium'))
    p=b.new_page()
    p.goto(os.getenv('BASE_URL','http://127.0.0.1:8765/'))
    p.evaluate('''async()=>{
        const [{defineData,summary,rows},{deriveSeries,completeness,anomalies},uat,area]=await Promise.all([
            import('./analysis.mjs'),import('./stats.mjs'),
            fetch('./uat_stats.json').then(r=>r.json()),fetch('./areas.json').then(r=>r.json())]);
        defineData(window.__FIRES__,window.__JT__,uat,area);
        const years=window.__FIRES__.daynight.map(r=>r.YEAR).sort((a,b)=>a-b);
        window.validation={summary,rows,deriveSeries,completeness,anomalies,uat,years};
    }''')
    check_intervals(p)
    check_anomalies(p)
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
