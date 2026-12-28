import {defineData,rows,summary} from './analysis.mjs';
import {Atlas,fmt,esc,finite,metrics,methods,layers,range,legendContent} from './map.mjs';
import {icon} from './icons.mjs';
import {renderStats,deriveSeries} from './stats.mjs';

const $=id=>document.getElementById(id);
const d=window.__FIRES__,jt=window.__JT__,recent=window.__RECENT__;
const years=(d?.by_year_src??[]).map(r=>r.YEAR).sort((a,b)=>a-b);
const first=years[0],last=years.at(-1);
const today=new Date().toISOString().slice(0,10);
const daysAgo=(date,n)=>new Date(Date.parse(date)-n*86400000).toISOString().slice(0,10);
const validStamp=typeof recent?.generated==='string'&&/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(recent.generated)&&finite(Date.parse(recent.generated));
const end=validStamp?recent.generated.slice(0,10):today;
const startDate=daysAgo(end,4);
const stamp=date=>date?.split('-').reverse().join('.')||'—';

const countyList=JGJ.features.map(f=>({id:f.properties.code,name:f.properties.jud_name,cc:f.properties.code,layer:'choro'}));
const countyNames=Object.fromEntries(countyList.map(r=>[r.id,r.name]));
const national='România';
const zenodoDoi = '10.5281/zenodo.25533771';
const citationTitle = 'FireAtlas România · v2.1.1';
const citation = `Budileanu, M. (2026). ${citationTitle} [Software]. Zenodo. https://doi.org/${zenodoDoi}`;

const labelLayer={choro:'map',uat:'map-pin',grid:'grid-3x3',points:'circle-dot',heat:'flame'};
const sources=['MODIS','SNPP','NOAA20','NOAA21','D','N'];
const cmpModes={side:'Alăturat',delta:'Diferență A − B'};
const node=(action,symbol,text,classes='btn',attrs='')=>`<button type="button" class="${classes}" data-a="${action}" ${attrs}>${symbol?icon(symbol):''}${text?`<span>${text}</span>`:''}</button>`;
const mini=(a,s,title,extra='')=>node(a,s,'','icon-btn '+extra,`title="${title}" aria-label="${title}"`);
const opt=(options,selected)=>Object.entries(options).map(([v,n])=>`<option value="${esc(v)}" ${String(selected)===v?'selected':''}>${esc(n)}</option>`).join('');
const select=(key,values,v,aria)=>`<select aria-label="${aria}" data-key="${key}" id="${key}">${opt(values,v)}</select>`;
const yearOpts=Object.fromEntries(years.map(y=>[y,y]));
const normalize=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().trim();
const getJSON=async file=>{const r=await fetch(file,{cache:'no-cache'});if(!r.ok)throw Error('Nu s-a încărcat '+file);return r.json();};
let atlas,areas,geo,uat,uatPromise,places=countyList,statsCleanup,playing,revision=0,multi=false,toastTimer,rankLimit=6,table,livePoints=[],allRows=[],allB=[],ranked=[],territories=[],result,resultB,rankLayer;
const defaults={tab:'map',layer:'choro',metric:'count',ids:[],from:first,to:last,compare:false,bfrom:2018,bto:2018,deltaMode:false,method:'jenks',classes:6,manual:[],opacity:.9,labels:true,source:'ALL',ujud:'',liveFrom:startDate,liveTo:end,sensor:'ALL',speed:900,view:null};
let state={...defaults};
const period=()=>range(state.from,state.to);
const periodB=()=>range(state.bfrom,state.bto);
const isDark=()=>document.documentElement.dataset.theme==='dark';
const admin=()=>['choro','uat'].includes(state.layer);
const tabLive=()=>state.tab==='live';
const nameOfSelection=()=>territories.length?territories.length===1?territories[0].name:territories.length+(state.layer==='uat'?' UAT-uri':' județe'):state.ujud?countyNames[state.ujud]:national;
function note(message){
 clearTimeout(toastTimer);$('toast').hidden=false;$('toast').textContent=message;
 toastTimer=setTimeout(()=>$('toast').hidden=true,4400);
}
function show(title,body,wide=false){
 $('dialog').className=wide?'wide':'';
 $('dialog').innerHTML=`<div class="dhead"><h2 id="dialog-title">${title}</h2>${mini('close','x','Închide')}</div><div class="dbody">${body}</div>`;
 if(!$('dialog').open)$('dialog').showModal();
}
function error(msg){$('loading').hidden=false;$('loading').innerHTML=`<strong>${esc(msg)}</strong><p>Verifică sincronizarea datelor și conexiunea.</p>${node('reload','refresh-cw','Reîncearcă')}`;}
async function loadUat(){
 if(uat)return;
 if(!uatPromise)uatPromise=Promise.all([getJSON('uat.topo.json').then(t=>topojson.feature(t,t.objects.units)),getJSON('uat_stats.json')]).then(([g,u])=>{
    if(g.features.length!==3186||u.total!==d.kpis.total)throw Error('Fișiere UAT nesincronizate');
    defineData(d,jt,u,areas);
    geo=g;uat=u;
    places=countyList.concat(geo.features.map(({properties:p})=>({id:p.siruta,name:p.name,cc:p.cc,layer:'uat'})));
 }).finally(()=>{uatPromise=null;});
 return uatPromise;
}
function readUrl(){
 const p=new URLSearchParams(location.search);
 const choose=(k,list,f)=>list.includes(p.get(k))?p.get(k):f;
 const yr=(k,f)=>years.includes(+p.get(k))?+p.get(k):f;
 const date=(k,f)=>/^\d{4}-\d{2}-\d{2}$/.test(p.get(k))&&finite(Date.parse(p.get(k)))?p.get(k):f;
 const s={...defaults};
 s.tab=choose('tab',['charts','live','map'],['j1','uat','src','dn'].some(k=>p.has(k))?'charts':'map');
 s.layer=choose('layer',Object.keys(layers),'choro');
 s.metric=choose('metric',Object.keys(metrics),'count');
 if(s.tab==='charts'&&(p.has('yf')||p.has('yt'))){s.from=yr('yf',first);s.to=yr('yt',last);}
 else if(p.get('tmode')==='all'){s.from=first;s.to=last;}
 else if(p.get('tmode')==='year')s.from=s.to=yr('y',last);
 else {s.from=yr('yf',first);s.to=yr('yt',last);}
 if(s.from>s.to)[s.from,s.to]=[s.to,s.from];
 s.compare=p.has('bfrom')&&p.has('bto');s.bfrom=yr('bfrom',2018);s.bto=yr('bto',2018);
 if(s.bfrom>s.bto)[s.bfrom,s.bto]=[s.bto,s.bfrom];
 s.deltaMode=s.compare&&p.get('mode')==='delta'&&['choro','uat'].includes(s.layer);
 s.method=choose('method',Object.keys(methods),s.method);
 s.classes=+choose('classes',['3','4','5','6','7'],String(s.classes));
 s.manual=(p.get('breaks')||'').split(',').filter(Boolean).map(Number).filter(x=>finite(x)&&x>=0).slice(0,6);
 if(s.method==='manual'&&(!s.manual.length||s.manual.some((x,i)=>i&&x<=s.manual[i-1])))s.method='jenks';
 if(p.has('alpha')&&+p.get('alpha')>=.15&&+p.get('alpha')<=1)s.opacity=+p.get('alpha');
 s.labels=p.get('labels')!=='0';
 s.ujud=choose('ujud',Object.keys(countyNames),'');
 if(!p.has('ids')&&(p.has('j1')||p.has('uat'))&&s.tab==='charts')s.layer=p.has('uat')?'uat':'choro';
 const ids=p.get('ids')?.split(',')||(s.layer==='uat'?[p.get('uat')]:[p.get('j1'),p.get('j2')]);
 s.ids=[...new Set(ids.filter(id=>id&&(/^[A-Z]{1,2}$|^\d{1,7}$/).test(id)))];
 if(s.layer!=='uat'||s.tab==='charts'&&p.has('uat')&&!p.has('ids'))s.ujud='';
 s.source=s.tab==='charts'&&!s.ids.length?choose('src',sources,choose('dn',['D','N'],'ALL')):'ALL';
 s.liveFrom=date('start',startDate);s.liveTo=date('end',end);s.sensor=choose('sensor',sources.slice(0,4),'ALL');
 const pos=p.get('view')?.split(',').map(Number);
 if(pos?.length===3&&pos[0]>37&&pos[0]<54&&pos[1]>10&&pos[1]<40&&pos[2]>=4&&pos[2]<=14)s.view=pos;
 return s;
}
function url(){
 const s=state;
 const p=new URLSearchParams({tab:s.tab,layer:s.layer,metric:s.metric,tmode:s.from===s.to?'year':s.from===first&&s.to===last?'all':'range'});
 if(s.from===s.to)p.set('y',s.from);
 else if(s.from!==first||s.to!==last){p.set('yf',s.from);p.set('yt',s.to);}
 if(s.ids.length)p.set('ids',s.ids.join(','));
 if(s.ujud)p.set('ujud',s.ujud);
 if(s.compare){p.set('bfrom',s.bfrom);p.set('bto',s.bto);if(s.deltaMode)p.set('mode','delta');}
 if(s.source!=='ALL')p.set('src',s.source);
 if(s.method!=='jenks')p.set('method',s.method);
 if(s.classes!==6)p.set('classes',s.classes);
 if(s.method==='manual')p.set('breaks',s.manual.join(','));
 if(!s.labels)p.set('labels',0);
 if(s.opacity!==defaults.opacity)p.set('alpha',s.opacity);
 if(s.view)p.set('view',s.view.join(','));
 if(tabLive()){p.set('start',s.liveFrom);p.set('end',s.liveTo);p.set('sensor',s.sensor);}
 return location.pathname+'?'+p;
}
function writeUrl(push=false){
 const next=url();
 if(location.pathname+location.search!==next)history[push?'pushState':'replaceState']({},'',next);
}
function header(){
 $('header').innerHTML=`<button class="brand" data-a="home"><img src="flame.svg" width="32" height="38" alt=""><span>Fire<span>Atlas</span></span><i>România</i></button>
 <nav aria-label="Secțiuni">${[['map','map','Hartă'],['charts','chart-no-axes-combined','Analize'],['calendar','calendar','Calendar'],['events','flame','Evenimente'],['land','layers','Terenuri'],['live','radar','Detecții recente']].map(([t,i,n])=>['calendar','events','land'].includes(t)?'<a class="navlink" href="'+t+'.html">'+icon(i)+'<span>'+n+'</span></a>':node('tab:'+t,i,n,'navlink',state.tab===t?'aria-current="page"':'')).join('')}</nav>
 <div class="header-end"><div class="stamp">${icon('clock-3')}<span>Actualizat <b>${stamp(d.kpis.last_update)}</b></span></div>
 ${node('cite','','Citează','btn citation-btn')}
 ${mini('help','circle-help','Despre date și metodologie')+mini('theme',isDark()?'sun':'moon','Schimbă tema')}<em></em>
 ${mini('share','share-2','Partajează selecția')+node('export','download','Exportă','btn primary','aria-label="Exportă"')}</div>`;
}
const searchBar=()=>`<div class="search-wrap">${icon('search')}<input id="search" autocomplete="off" type="search" placeholder="Caută localitate sau județ" aria-label="Caută localitate sau județ" aria-controls="matches"><kbd>/</kbd><div id="matches" hidden></div></div>`;
async function search(){
 const input=$('search'),q=normalize(input.value);
 const box=$('matches');box.hidden=false;
 if(!uat){
   box.textContent='Se încarcă localitățile…';
   try{await loadUat();}catch{box.textContent='Localitățile nu sunt disponibile.';return;}
   if(input!==$('search')||q!==normalize(input.value)||box.hidden)return;
 }
 const list=places.filter(r=>!q?r.layer==='choro':normalize(r.name+' '+r.cc+' '+r.id).includes(q))
 .sort((a,b)=>Number(normalize(b.name).startsWith(q))-Number(normalize(a.name).startsWith(q))||Number(a.layer==='uat')-Number(b.layer==='uat')||a.name.localeCompare(b.name,'ro')).slice(0,40);
 box.innerHTML=list.map(r=>`<button data-a="found:${r.layer}:${r.id}">${icon(r.layer==='uat'?'map-pin':'map')}<span>${esc(r.name)}<small>${r.layer==='uat'?esc(countyNames[r.cc])+' · SIRUTA '+r.id:'Județ · '+r.cc}</small></span></button>`).join('')||'<p>Niciun rezultat</p>';
}
function tools(){
 const s=state;
 $('map-tools').innerHTML=tabLive()?`<span class="pill">${icon('satellite')} NASA FIRMS · NRT</span>`:
 `${searchBar()}<div class="tool-group">${node('layer',labelLayer[s.layer],layers[s.layer]+icon('chevron-down'),'btn','id="layer" aria-label="Straturi · '+layers[s.layer]+'" title="Straturi"')+mini('style','sliders-horizontal','Stil cartografic')+node('compare','columns-2','Compară','btn compare '+(s.compare?'active':''),'aria-label="Compară perioade"')}</div>`;
 $('map-controls').innerHTML=`<div>${mini('in','plus','Mărește')+mini('out','minus','Micșorează')+mini('fit','locate-fixed','Încadrează România')}</div>
 ${!tabLive()&&admin()?`<div>${mini('multi','mouse-pointer-click','Selecție multiplă',multi?'active':'')+mini('box','square-dashed','Selecție dreptunghiulară')}</div>`:''}
 <div>${mini('expand','maximize','Extinde sau restrânge harta')}</div>`;
}
function periodControls(){
 return `<div class="period-group">${node('period','calendar-days',(state.compare?'A · ':'')+period()+icon('chevron-down'),'btn period','aria-label="Perioada A"')}
 ${state.compare?node('compare','columns-2','B · '+periodB(),'btn period b')+mini('uncompare','x','Oprește comparația'):''}</div>`;
}
function timeline(){
 const {yearly}=result,mx=Math.max(...yearly.map(y=>y.count),1);
 $('timeline').innerHTML=`<div class="tl-top"><div class="title-row">${icon('chart-column')}<b>Detecții anuale</b><span>${esc(nameOfSelection())}</span></div>
 <div class="tl-actions">${periodControls()}${node('all','','Toți anii','btn all-years')}${mini('play',playing?'pause':'play',playing?'Pauză':'Redă anii','play')}${mini('speed','timer','Viteza redării')}</div></div>
 <div class="bars">${yearly.map(({year,count},i)=>{
   const a=year>=state.from&&year<=state.to,b=state.compare&&year>=state.bfrom&&year<=state.bto;
   return `<button data-a="year:${year}" class="bar ${a?'on':''} ${b?'other':''} ${i%5===0&&i<yearly.length-3||i===yearly.length-1?'tick':''}" aria-label="${year} · ${fmt(count)}" title="${year} · ${fmt(count)} detecții${coverage.get(year)?'':' · Acoperire parțială sau incertă'}" aria-pressed="${a}"><i style="height:${count==null?0:Math.max(3,100*count/mx)}%"></i><span>${year}</span></button>`;
 }).join('')}</div>
 <div class="tl-foot"><span>${icon('info')} ${'Ani cu acoperire parțială · Disponibilitatea senzorilor variază'}</span><button data-a="help">Metodologie ${icon('arrow-up-right')}</button></div>`;
}
import {completeness} from './stats.mjs';
const coverage=d&&completeness(d,'ALL').signatures;
const gaps=()=>years.filter(y=>state.from<=y&&y<=state.to&&!coverage.get(y));
function comparable(){
 const {from,to,bfrom,bto}=state;
 const sig=coverage.get(from);
 return !!sig&&to-from===bto-bfrom&&years.every(y=>!(from<=y&&y<=to||bfrom<=y&&y<=bto)||coverage.get(y)===sig);
}
function profile(){
 const s=state;
 const {peak}=deriveSeries(result,s.from,s.to);
 const total=summary('choro',[],s.from,s.to);
 const unit=territories[0],local=s.ids.length||s.ujud;
 const pos=s.ids.length===1?ranked.findIndex(r=>r.id===unit.id):-1;
 const partial=gaps();
 const kpi=(i,name,v,u='')=>`<div><span>${icon(i)}${name}</span><b>${v} <small>${v==='—'?'':u}</small></b></div>`;
 const title=rankLayer==='uat'?'localități':'județe';
 const missing=territories.filter(t=>!allRows.some(r=>r.id===t.id)).length;
 const mean=ranked.reduce((n,r)=>n+r.count,0)/ranked.length;
 $('profile').innerHTML=`<section class="summary"><div class="overline">${icon('activity')} Profil teritorial ${local?mini('clear','x','Resetează selecția'):node('tab:charts','chart-line','Analize','text-link')}</div>
 <h1>${local?icon('map-pin'):'<i class="flag"></i>'}${esc(nameOfSelection())}</h1>
 <div class="sub">${s.layer==='uat'&&territories.length===1?esc(countyNames[unit.cc])+' · SIRUTA '+unit.id+' · ':''}${period()} ${pos>=0?' · Rang '+(pos+1)+' / '+ranked.length+' după '+metrics[s.metric]:''}</div>
 ${territories.length>1?chips():''}
 <div class="total" id="k-tot" aria-live="polite">${fmt(result.count)}</div>
 <div class="sub">Detecții satelitare ${local&&finite(result.count)?' · '+fmt(100*result.count/total.count)+'% din România':''}</div>
 ${missing?`<p class="warn">${missing} teritorii fără rânduri. Total doar pe date disponibile.</p>`:''}
 ${s.compare?`<p class="warn">B · ${periodB()} · ${fmt(resultB.count)} detecții<br>${comparable()?'Aceleași produse active la nivel național. Acoperirea locală nu este garantată.':'Comparație directă nevalidată. Durată, luni sau senzori diferiți.'}</p>`:''}
 <div class="kpis">${kpi('zap','FRP mediu',fmt(result.frp_mean),'MW')+kpi('flame','FRP maxim',fmt(result.frp_max),'MW')+kpi('grid-2x2','Densitate ≈',fmt(result.density),'/ 100 km²')+kpi('trending-up','An de vârf',peak?.year||'—')}</div>
 ${local?`<p class="sub">Media pe ${title} cu date · ${fmt(mean)} detecții${s.ujud?' în '+esc(countyNames[s.ujud]):' în țară'}</p>${node('tab:charts','chart-line','Analizează selecția','btn wide-btn')}`:''}</section>
 <section class="rank"><div class="rank-head"><h2>Top ${title}</h2>${node('table','table','Tabel','text-link')}</div>
 <div class="sub">${metrics[s.metric]} · ${period()}</div>
 <ol>${ranked.slice(0,rankLimit).map((r,i)=>`<li><button data-a="rank:${r.id}" class="${s.ids.includes(r.id)?'picked':''}"><small>${i+1}</small><span>${esc(r.name)}${rankLayer==='uat'?' · '+r.cc:''}</span><b>${fmt(r[s.metric])}</b><i><i style="width:${100*r[s.metric]/(ranked[0][s.metric]||1)}%"></i></i></button></li>`).join('')}</ol>
 ${node('table','','Vezi toate ('+ranked.length+')'+icon('arrow-right'),'btn wide-btn')}</section>
 <div class="notice">${icon('info')}<div>${partial.length?'Acoperire parțială sau incertă în '+partial.join(', ')+'. ':''}Același foc poate fi detectat de mai multe ori. Densitatea folosește arii generalizate.</div></div>`;
}
const chips=()=>`<div class="chips">${territories.map(r=>node('remove:'+r.id,'x',esc(r.name)+(r.layer==='uat'?' · '+r.cc:''),'btn')).join('')}</div>`;
const targetRows=(from,to)=>rows(admin()?state.layer:'grid',from,to).filter(r=>!state.ujud||r.cc===state.ujud);
const metricOK=k=>allRows.concat(allB).every(r=>finite(r[k]))&&(admin()||k!=='density');
function refreshData(){
 if(state.requestedMetric)state.metric=state.requestedMetric;
 state.requestedMetric=null;
 const s=state;
 const available=places.filter(p=>p.layer===s.layer&&(!s.ujud||p.cc===s.ujud));
 const lookup=new Map(available.map(r=>[r.id,r]));
 const requested=s.ids.length;
 s.ids=s.ids.filter(id=>lookup.has(id));
 if(requested!==s.ids.length)note('Coduri teritoriale invalide omise. Verifică selecția.');
 territories=s.ids.map(id=>lookup.get(id));
 if(s.ujud||s.ids.length||s.tab!=='charts')s.source='ALL';
 const county=s.ujud&&!s.ids.length;
 const get=(a,b)=>summary(county?'choro':s.layer,county?[s.ujud]:s.ids,a,b,s.source);
 result=get(s.from,s.to);resultB=s.compare?get(s.bfrom,s.bto):null;
 allRows=targetRows(s.from,s.to);allB=s.compare?targetRows(s.bfrom,s.bto):[];
 if(!metricOK(s.metric)){s.requestedMetric=s.metric;s.metric='count';note('Indicator indisponibil pentru această selecție. Se afișează numărul de detecții.');}
 if(s.deltaMode&&(!s.compare||!admin()||!comparable())){
   s.deltaMode=false;note('Nu se pot calcula diferențe pentru aceste perioade sau straturi.');
 }
 rankLayer=s.layer==='uat'?'uat':'choro';
 ranked=(admin()?allRows.slice():rows('choro',s.from,s.to)).filter(r=>finite(r[s.metric])).sort((a,b)=>b[s.metric]-a[s.metric]);
}
function charts(){
 const s=state;
 $('filters').innerHTML=searchBar()+mini('multi','mouse-pointer-click','Selecție multiplă',multi?'active':'')+periodControls()+node('compare','columns-2','Compară')+node('reset','rotate-ccw','Resetează')+chips();
 const county=s.ujud&&!s.ids.length;
 statsCleanup=renderStats($('stats'),{state:county?{...s,layer:'choro',ids:[s.ujud]}:s,data:d,jt,season:jt.season,summary:result,summaryB:resultB,
 territories:county?countyList.filter(p=>p.id===s.ujud):territories,selectPeriod:setYears,
 setSource:source=>change({source,ids:[],ujud:''}),csv,saveChart,fmt,icon});
}
async function draw(reset=false,focus=false,push=false){
 const v=++revision,s=state;
 document.body.dataset.ready='false';
 try{
 if(!tabLive()&&s.layer==='uat'&&!uat){
   $('loading').textContent='Se încarcă limitele UAT…';$('loading').hidden=false;
   await loadUat();
 }
 if(v!==revision)return;
 statsCleanup?.();statsCleanup=null;
 $('filters').replaceChildren();$('map-tools').replaceChildren();
 $('loading').hidden=true;
 $('explore').hidden=s.tab==='charts';$('analytics').hidden=s.tab!=='charts';
 document.body.dataset.tab=s.tab;
 header();
 if(!tabLive())refreshData();
 if(s.tab==='charts')charts();
 else{
   tools();
   if(tabLive())renderLive();else{
    profile();timeline();
    if(s.requestedMetric)$('profile').insertAdjacentHTML('afterbegin',
      `<p class="warn" role="status">${esc(metrics[s.requestedMetric])} nu este disponibil pentru selecția curentă. Harta arată numărul detecțiilor. Indicatorul revine când datele permit.</p>`);
   }
   const shapes=tabLive()||s.layer!=='uat'?JGJ:s.ujud?{type:'FeatureCollection',features:geo.features.filter(f=>f.properties.cc===s.ujud)}:geo;
   const scale=atlas.render(s,tabLive()?[]:allRows,tabLive()?[]:allB,shapes,livePoints,reset);
   $('maps').querySelectorAll('.period-label').forEach(el=>el.remove());
   if(!tabLive()){
    $('legend').innerHTML=legendContent(s,scale)+(admin()&&allRows.length<shapes.features.length&&!s.deltaMode?'<small>Gri · fără date</small>':'');
    if(s.compare&&!s.deltaMode)$('maps').insertAdjacentHTML('beforeend',`<div class="period-label" data-side="A">A · ${period()}</div><div class="period-label" data-side="B">B · ${periodB()}</div>`);
   }
   if(focus||reset&&!s.view){
    if(tabLive())atlas.live(livePoints);
    else if(s.ids.length||s.ujud)atlas.zoomTo(s.ids.length?s.ids:shapes.features.map(f=>f.properties.siruta));
   }
 }
 writeUrl(push);
 document.body.dataset.ready='true';
 }catch(e){if(v===revision){error(e.message);stop();}}
}
function stop(){if(playing){clearInterval(playing);playing=null;if(result)timeline();}}
function change(patch={},reset=false,focus=false,push=false){
 stop();
 if(reset)state.view=null;
 if('metric' in patch)state.requestedMetric=null;
 Object.assign(state,patch);
 if(push){$('profile').scrollTop=0;window.scrollTo(0,0);}
 return draw(reset,focus,push);
}
function setYears(from,to){change({from,to});}
function choose(layer,id,shift=false){
 const ids=(multi||shift)&&state.layer===layer?(state.ids.includes(id)?state.ids.filter(x=>x!==id):[...state.ids,id]):[id];
 const ujud=state.ujud&&places.some(r=>r.id===id&&r.cc===state.ujud)?state.ujud:'';
 change({layer,ids,ujud,source:'ALL'},true,true,true);
}
function play(){
 if(playing)return stop();
 let year=state.from===state.to?state.from:first-1;
 const next=()=>{year=year>=last?first:year+1;state.from=state.to=year;draw();};
 playing=setInterval(next,state.speed);next();
}
function point(p){
 show('Observație FIRMS',`<div id="live-detail-text"><h3>${esc(p.uat)} · ${esc(p.jud)}</h3><p>${stamp(p.date)} · ${esc(p.time.slice(0,2)+':'+p.time.slice(2))} UTC · ${p.dn==='N'?'Noapte':'Zi'}</p><p>${p.lat}° N · ${p.lon}° E</p><p>${esc(p.src)} · ${esc(p.sat)} · FRP ${fmt(p.frp)} MW</p>Încredere · ${esc(p.confidence??'indisponibilă')}<p>Atribuire aproximativă pe limite generalizate.</p></div>`);
 atlas.main.setView([p.lat,p.lon],10);
}
const liveValid=()=>validStamp&&recent.days_covered===5&&Array.isArray(recent.points)&&recent.count===recent.points.length&&finite(Date.parse(recent.generated))&&recent.points.every(p=>p&&p.frp>=0&&typeof p.date==='string'&&[p.lat,p.lon,p.frp].every(finite)&&typeof p.time==='string'&&finite(Date.parse(p.date))&&p.date<=end);
function renderLive(){
 const {liveFrom:a,liveTo:b,sensor}=state;
 const days=(Date.parse(b)-Date.parse(a))/86400000+1;
 const valid=liveValid(),rangeOk=days>=1&&days<=7;
 const inside=rangeOk&&a>=startDate&&b<=end;
 const ok=inside&&valid;
 const points=ok?recent.points.filter(p=>p.date>=a&&p.date<=b&&(sensor==='ALL'||sensor===p.src)):[];
 livePoints=points.filter(p=>!p.unassigned);
 const n=livePoints.length,age=(Date.now()-Date.parse(recent?.generated))/36e5;

 const feeds=valid&&recent.feed_rows;
 const health=valid&&recent.health;
 const empty=feeds?sources.slice(0,4).filter(k=>feeds[k]===0&&(!health||health[k]?.state==='empty')):[];
 const partial=health&&sources.slice(0,4).filter(k=>['invalid','offline'].includes(health[k]?.state)||health[k]?.gap);
 const labels={retired:'retras din actualizare',ok:'răspuns valid',empty:'fără observații în interval',offline:'indisponibil',invalid:'date respinse'};
 const details=feeds?sources.slice(0,4).map(k=>{
   const info=health?.[k];
   const state=info?.state;
   const count=state==='retired'||state==='invalid'||state==='offline'?'—':fmt(feeds[k]);
   return `<p><b>${k} · ${count}</b> ${esc(labels[state]||'')+(info?.window>5?' · '+info.window+' zile cu recuperări · ':' ')+esc(Object.entries(info?.platforms||{}).map(([k,n])=>k+' ('+n+')').join(', '))}<br>${info?.last_valid?'Ultimul răspuns valid · '+esc(info.last_valid):''}${info?.gap?' · date incomplete pentru o parte din interval':''}</p>`;
 }).join(''):'';
 const warning=empty.length?' · Acoperire incertă · fără observații primite de la '+empty.join(', '):'';
 const status=!valid?'Eroare de încărcare sau fișier NRT incomplet':!rangeOk?'Selectează 1–7 zile consecutive':!inside?'Fără date zilnice pentru intervalul integral':age>12?'Date vechi de '+Math.floor(age)+' ore':age<0?'Oră de generare în viitor':'Date generate acum '+Math.floor(age)+' h';
 const months=d.heatmap.map(r=>({date:r.YEAR+'-'+String(r.MONTH).padStart(2,'0'),n:r.count})).filter(m=>m.date>=a.slice(0,7)&&m.date<=b.slice(0,7));
 $('profile').innerHTML=`<section class="summary"><div class="overline">${icon('radar')} Flux NASA FIRMS</div><h1>Detecții recente</h1>
 <p id="live-status" class="warn">${status}${partial?.length?' · Actualizare parțială · '+partial.join(', '):''}${warning}</p>
 <a href="https://github.com/mariusbudileanu/romania-fire-dashboard/actions/workflows/update_firms.yml" target="_blank" rel="noopener">Verifică actualizările FIRMS ↗</a>
 ${feeds?`<details class="sub"><summary>Starea surselor FIRMS</summary>Numărul de observații primite în ultimele cinci zile UTC include și punctele din afara României. Acoperirea poate fi incompletă.${details}
 ${health?`Pentru totalurile locale sunt luate în calcul doar detecțiile din interiorul unei singure unități administrative.`:''}</details>`:''}
 <p>${valid?stamp(end)+' · '+recent.generated.slice(11,19)+' UTC<br>'+stamp(startDate)+' – '+stamp(end)+' (zi parțială)':'Date indisponibile'}</p>
 <div class="pair"><label>De la<input type="date" id="live-date-from" value="${a}"></label><label>Până la<input type="date" id="live-date-to" value="${b}"></label></div>
 <label>Senzor${select('sensor',{ALL:'Toate produsele',...Object.fromEntries(sources.slice(0,4).map(s=>[s,s]))},sensor,'Senzor')}</label>
 <div class="pair">${node('recent','','Ultimele 5 zile')+node('dates','filter','Aplică','btn primary')}</div>
 <div class="kpis"><div><span>Observații atribuite</span><b id="lk-count">${ok?n:'—'}</b></div><div><span>FRP mediu · MW</span><b id="lk-frp-mean">${n?fmt(livePoints.reduce((x,p)=>x+p.frp,0)/n):'—'}</b></div></div>
 <p class="sub">${ok?'Zero indică absența punctelor eligibile în selecție. ':''}Încredere în detaliile punctului, când există. ${recent?.unassigned_in_bbox!=null?recent.unassigned_in_bbox+" puncte neatribuite în fereastra de cinci zile.":""} Atribuire aproximativă. Fără rol de avertizare.</p></section>
 <section id="live-list">${ok?livePoints.map((p,i)=>`<button class="live-row" data-a="point:${i}"><span>${esc(p.uat)} · ${esc(p.jud)}<small>${stamp(p.date)} · ${esc(p.src)}</small></span><b>${fmt(p.frp)} MW</b></button>`).join(''):rangeOk&&valid&&!months.length?"Fără context lunar disponibil":rangeOk&&valid?'Context lunar național · toate produsele'+months.map(m=>`<p>${m.date} · ${fmt(m.n)}</p>`).join(''):''}</section>`;
 $('legend').innerHTML='<b>FRP · MW</b><div class="ramp">'+['#138574','#2583c9','#edae23','#f0652f','#bf1728'].map(c=>`<i style="background:${c}"></i>`).join('')+'</div><div class="ticks"><span>≤ 2</span><span>≤ 5</span><span>≤ 15</span><span>≤ 50</span><span>&gt; 50</span></div>';
}
import {csv,saveChart,mapPNG} from './exports.mjs';
function styleMenu(){
 const s=state;
 show('Stil cartografic',`<label>Indicator<select data-key="metric" id="metric">${Object.entries(metrics).map(([k,t])=>`<option value="${k}" ${metricOK(k)?'':'disabled'} ${s.metric===k?'selected':''}>${t}</option>`).join('')}</select></label>
 ${s.deltaMode||s.layer==='heat'?'<p>Scară relativă fixă pentru această reprezentare.</p>':`<div class="pair"><label>Clasificare${select('method',methods,s.method,'Metodă')}</label><label>Clase${select('classes',{3:3,4:4,5:5,6:6,7:7},s.classes,'Clase')}</label></div>
 <label id="break-field">Praguri crescătoare separate prin spațiu (1–6)<input id="breaks" value="${s.manual.join(' ')}" placeholder="100 500 1000"></label>`}
 <label>Opacitate<input type="range" min="15" max="100" value="${s.opacity*100}" id="opacity"></label>
 ${s.layer==='choro'?`<label><input id="labels" type="checkbox" ${s.labels?'checked':''}> Coduri județene</label>`:''}
 <p>Indicatorii fără date suficiente sunt dezactivați. Densitatea este aproximativă. Culorile includ limita superioară a clasei.</p><p role="alert" id="feedback"></p>${node('style-apply','check','Aplică','btn primary')}`);
 if($('method')){
  const toggle=()=>{$('break-field').hidden=$('method').value!=='manual';$('classes').disabled=!$('break-field').hidden;};
  $('method').onchange=toggle;toggle();
 }
}
function periodMenu(compare){
 const s=state;
 const inputs=(b,f,t)=>`<h3>${b?'B · Referință':'A · Perioada analizată'}</h3><div class="pair"><label>De la${select(b+'from',yearOpts,f,'De la')}</label><label>Până la${select(b+'to',yearOpts,t,'Până la')}</label></div>`;
 show(compare?'Compară perioade':'Selectează perioada',inputs('',s.from,s.to)+(compare?inputs('b',s.compare?s.bfrom:last-2,s.compare?s.bto:last-2)+(admin()&&s.tab==='map'?`<label>Reprezentare${select('mode',cmpModes,s.deltaMode?'delta':'side','Reprezentare')}</label>`:'')+
 '<p>Diferențele necesită aceeași durată, toate lunile reprezentate și aceleași produse active la nivel național. Acoperirea locală poate varia.</p>':'')+'<p id="feedback" role="alert"></p>'+node('period-apply','check','Aplică','btn primary')+(compare&&s.compare?node('uncompare','x','Oprește comparația'):''));
}
function openTable(){
 table={key:state.metric,dir:-1};
 show('Clasament · '+layers[rankLayer]+' · '+period(),`<div class="pair"><input type="search" aria-label="Filtrează" id="query" placeholder="Filtrează după nume sau cod">${node('table-csv','download','CSV')}</div><div class="scroll"><table id="ranking"></table></div>`,true);
 $('query').oninput=fillTable;fillTable();
}
const fields={name:'Nume',id:'Cod',cc:'Județ',...metrics,area:'Arie ≈ km²'};
function fillTable(){
 const keys=Object.keys(fields),{key,dir}=table;
 table.rows=ranked.filter(r=>normalize(r.name+' '+r.id+' '+r.cc).includes(normalize($('query').value))).sort((a,b)=>a[key]==null?b[key]==null?0:1:b[key]==null?-1:dir*(typeof a[key]==='string'?a[key].localeCompare(b[key],'ro'):a[key]-b[key]));
 $('ranking').innerHTML=`<thead><tr>${keys.map(k=>`<th>${node('sort:'+k,k===key?(dir>0?'arrow-up':'arrow-down'):'arrow-up-down',fields[k],'')}</th>`).join('')}</tr></thead><tbody>${table.rows.map(r=>`<tr>${keys.map(k=>`<td>${k==='name'?node('rank:'+r.id,'',esc(r.name),'text-link'):typeof r[k]==='string'?esc(r[k]):fmt(r[k])}</td>`).join('')}</tr>`).join('')}</tbody>`;
}
function downloadRows(list,keys,head){
 csv('FireAtlas-'+period(),['Perioada',...head],list.map(r=>[period(),...keys.map(k=>r[k])]));
}
async function exportData(png){
 const s=state;
 if(png){
   const title=tabLive()?'Detecții recente · '+(s.sensor==="ALL"?"Toate produsele":s.sensor):layers[s.layer]+' · '+metrics[s.metric];
   const subtitle=tabLive()?s.liveFrom+' – '+s.liveTo+' · UTC':nameOfSelection()+' · '+(s.compare?'A '+period()+' / B '+periodB():period());
   const foot=tabLive()?$('live-status').textContent+' · Ziua generării este parțială. Fără rol de avertizare.':[
    s.compare&&!comparable()?'Comparație nevalidată.':'',admin()?'Limite generalizate. Gri fără date.':'Centre de celule 0,1°'+(s.layer==='heat'?' netezite, semnal relativ.':', fără precizie de punct.'),
    'Detecții repetabile. Acoperire variabilă.'].join(' ');
   await mapPNG(title,subtitle,foot);
 }else if(tabLive()){
   const keys=['date','time','lat','lon','jud','uat','src','sat','frp','dn','confidence','version','siruta','scan','track'];
   csv('FIRMS-'+s.liveFrom+'-'+s.liveTo,[...keys,'snapshot_utc','product_status','gap'],livePoints.map(p=>[...keys.map(k=>p[k]??''),recent.generated,recent.health?.[p.src]?.state??'unknown',recent.health?.[p.src]?.gap??'unknown']));
 }else if(s.tab==='charts'){
   csv('FireAtlas-'+period(),['Teritoriu','Filtru','An','Detecții'],deriveSeries(result,s.from,s.to).values.map(y=>[nameOfSelection(),s.source,y.year,y.count]));
 }else{
   const keys=Object.keys(fields);
   const list=(a,p)=>a.filter(r=>!s.ids.length||s.ids.includes(r.id)).map(r=>[p,...keys.map(k=>r[k])]);
   csv('FireAtlas-'+s.layer+'-'+period(),['Perioada',...Object.values(fields)],[...list(allRows,period()),...list(allB,periodB())]);
 }
}
function close(){$('dialog').close();}
async function action(key){
 const [a,k,id]=key.split(':'),s=state;
 if(!['play','year'].includes(a))stop();
 switch(a){
 case 'reload':return location.reload();
 case 'close':return close();
 case 'theme':
   document.documentElement.dataset.theme=isDark()?'light':'dark';
   try{localStorage.setItem('atlas-theme',document.documentElement.dataset.theme);}catch{}
   return draw();
 case 'home':case 'reset':multi=false;return change({...defaults,tab:a==='home'?'map':s.tab},true,false,true);
 case 'tab':
   if(s.source!=='ALL'&&k!=='charts')note('Harta reunește toate produsele și trecerile.');
   return change({tab:k},tabLive()||k==='live'||k==='map'&&!s.view,false,true);
 case 'help':return show('Despre FireAtlas',`<p>Fiecare detecție este o anomalie termică din arhiva NASA FIRMS atribuită României. Același foc poate fi detectat repetat. Sursele pot fi și industriale. Numărul de observații nu măsoară incendii distincte, suprafețe arse sau durate.</p>
 <p><a href="sentinel.html">Copernicus Sentinel-3 · import local experimental ↗</a></p>
 <h3>Cum explorezi harta</h3><p>Apasă / pentru căutare. Folosește Shift + clic pentru mai multe teritorii de același tip sau alege două colțuri ale unui dreptunghi pentru a include centrele de încadrare. Apasă Esc pentru anulare. Selectează un an în cronologie sau compară două perioade.</p>
 <h3>Acoperire · FireAtlas 2.8.0</h3><p>${fmt(d.coverage.standard)} detecții standard și ${fmt(d.coverage.preliminary)} preliminare. Pentru ${fmt(d.coverage.provisional_location)} observații, atribuirea teritorială este provizorie. NOAA-21 contribuie din martie 2023.</p>
 <h3>Indicatori și limite</h3><p>FRP este puterea radiativă a focului în MW. Densitatea este numărul de detecții la 100 km² pe interval, cu arii aproximative în EPSG:3035. Contururile de pe hartă sunt orientative. Atribuirea detecțiilor din apropierea limitelor poate fi incertă. Centrele grilei nu localizează detecțiile. Stratul termic estompează vizual valorile grilei și depinde de zoom.</p>
 <p>Liniuța marchează lipsa datelor. Pentru comparații în timp, selectează același produs în fila Analize. Introducerea VIIRS în 2012 modifică seria. Anul curent este parțial. Unele medii istorice sunt rotunjite. Totalurile lunare nu indică zilele exacte ale detecțiilor. Fluxul recent nu este un serviciu de avertizare.</p>
 <a href="https://github.com/mariusbudileanu/romania-fire-dashboard/blob/main/METHODOLOGY.md" target="_blank" rel="noopener">Metodologie și surse ↗</a>`);
 case 'cite':
   return show('Citează FireAtlas',`<p>Atlas online · v2.8.0 · date la ${stamp(d.kpis.last_update)} UTC. Pentru rezultate, menționează data și selecția folosită.</p><p>Versiunea arhivată a programului · v2.1.1</p><p><a href="https://doi.org/${zenodoDoi}" target="_blank" rel="noopener">DOI ${zenodoDoi} · Zenodo ↗</a></p>
   <label>Referință bibliografică<textarea id="citation-text" class="citation-text" readonly rows="4">${esc(citation)}</textarea></label>
   ${node('copy-cite','copy','Copiază citarea','btn primary')}`);
 case 'copy-cite':
   try {
     await navigator.clipboard.writeText(citation);
     close();
     note('Citare copiată');
   } catch {
     $('citation-text').focus();
     $('citation-text').select();
   }
   return;
 case 'share':
   writeUrl();show('Partajează selecția',`<label>Legătură permanentă<input readonly id="permalink" value="${esc(location.href)}"></label>${node('copy','copy','Copiază','btn primary')}`);return $('permalink').select();
 case 'copy':
   try{await navigator.clipboard.writeText($('permalink').value);close();note('Legătură copiată');}catch{$('permalink').select();}return;
 case 'export':return show('Exportă',`<p>${tabLive()?'Punctele atribuite din selecția recentă':s.tab==='charts'?'Seria anuală A. Graficele au export individual.':'Valorile observate · '+esc(nameOfSelection())+' · '+period()+(s.compare?' / '+periodB():'')}</p>
 ${s.tab==='charts'?'':node('png','image','Hartă PNG','btn primary')}${tabLive()&&!livePoints.length?'':node('csv','file-down','Date CSV')}`);
 case 'png':case 'csv':close();try{await exportData(a==='png');}catch(e){note('Export nereușit · '+e.message);}return;
 case 'layer':return show('Straturi',Object.entries(layers).map(([v,t])=>node('layer-set:'+v,labelLayer[v],t,'btn layer-option '+(s.layer===v?'active':''))).join('')+
   (s.layer==='uat'?`<label>Județ${select('ujud',{'':'Toate județele',...countyNames},s.ujud,'Județ')}</label>`:'')+
   '<p>Grila și simbolurile folosesc celule de 0,1°. Stratul termic netezește semnalul lor relativ. Centrele nu reprezintă locațiile reale ale detecțiilor.</p>');
 case 'layer-set':close();return change({layer:k,ids:[],ujud:''},true,false,true);
 case 'style':return styleMenu();
 case 'style-apply':{
   const method=$('method')?.value??s.method;
   const manual=$('breaks')?.value.trim().split(/\s+/).filter(Boolean).map(v=>Number(v.replace(',','.')))??s.manual;
   if(method==='manual'&&(!manual.length||manual.length>6||manual.some((v,i)=>!finite(v)||v<0||i&&v<=manual[i-1])))return $('feedback').textContent='Introdu între 1 și 6 valori pozitive, strict crescătoare.';
   close();return change({metric:$('metric').value,method,manual,classes:+$('classes')?.value||s.classes,opacity:+$('opacity').value/100,labels:$('labels')?.checked??s.labels});
 }
 case 'period':case 'compare':return periodMenu(a==='compare');
 case 'period-apply':{
   const patch={from:+$('from').value,to:+$('to').value};
   if($('bfrom'))Object.assign(patch,{compare:true,bfrom:+$('bfrom').value,bto:+$('bto').value,deltaMode:$('mode')?.value==='delta'});
   if(patch.from>patch.to||patch.bfrom>patch.bto)return $('feedback').textContent='Anul de început trebuie să preceadă sfârșitul intervalului.';
   close();return change(patch,!!patch.compare);
 }
 case 'uncompare':close();return change({compare:false,deltaMode:false},true);
 case 'multi':multi=!multi;note(multi?'Adaugă sau elimină teritorii de același tip':'Selecție simplă');return draw();
 case 'box':atlas.startBox();return note('Alege două colțuri. Se includ centrele de încadrare ale teritoriilor.');
 case 'expand':$('explore').classList.toggle('expanded');return change({},true);
 case 'fit':return atlas.fit();
 case 'in':return atlas.main.zoomIn(.75);
 case 'out':return atlas.main.zoomOut(.75);
 case 'table':return openTable();
 case 'sort':table.dir=table.key===k?-table.dir:1;table.key=k;return fillTable();
 case 'table-csv':return downloadRows(table.rows,Object.keys(fields),Object.values(fields));
 case 'rank':close();return choose(rankLayer,k);
 case 'remove':return choose(s.layer,k,true);
 case 'found':return choose(k,id);
 case 'clear':return change({ids:[],ujud:''},true);
 case 'year':return setYears(+k,+k);
 case 'all':return setYears(first,last);
 case 'play':return play();
 case 'speed':return show('Redare',select('speed',{450:'Rapid · 0,45 s',900:'Normal · 0,9 s',1800:'Lent · 1,8 s'},s.speed,'Viteză'));
 case 'dates':{
   const liveFrom=$('live-date-from').value,liveTo=$('live-date-to').value;
   if(!liveFrom||!liveTo)return note('Completează ambele date');
   return change({liveFrom,liveTo,sensor:$('sensor').value},true,true);
 }
 case 'recent':return change({liveFrom:startDate,liveTo:end,sensor:'ALL'},true,true);
 case 'point':return point(livePoints[+k]);
 }
}
document.addEventListener('click',e=>{
 const a=e.target.closest('[data-a]');
 if(a)action(a.dataset.a);
 if(!e.target.closest('.search-wrap')&&$('matches'))$('matches').hidden=true;
});
document.addEventListener('change',e=>{
 if(e.target.id==='ujud'){close();change({ujud:e.target.value,ids:[]},true,true);}
 if(e.target.id==='speed'){close();state.speed=+e.target.value;}
});
document.addEventListener('input',e=>{if(e.target.id==='search')search();});
document.addEventListener('keydown',e=>{
 if(e.key==='Escape'){atlas?.cancelBox();if($('matches'))$('matches').hidden=true;}
 if($('dialog').open)return;
 if(e.key==='/'&&!e.target.matches('input,select')&&$('search')){e.preventDefault();$('search').focus();}
 if(e.target.id==='search'&&$('matches')&&!$('matches').hidden){
   if(e.key==='Enter')$('matches').querySelector('button')?.click();
   if(e.key==='ArrowDown')$('matches').querySelector('button')?.focus();
 }
});
window.addEventListener('popstate',()=>{stop();close();state=readUrl();draw(true);});
async function init(){
 if(!d||!jt)throw Error('Arhiva principală nu este disponibilă');
 const [ar,context]=await Promise.all([getJSON('areas.json'),getJSON('basemap/context.geojson')]);
 areas=ar;defineData(d,jt,null,areas);
 state=readUrl();
 atlas=new Atlas(context,{
   move:(p,z)=>{if(document.body.dataset.ready!=='true')return;state.view=[+p.lat.toFixed(5),+p.lng.toFixed(5),+z.toFixed(2)];writeUrl();},
   hint:note,point,box:ids=>change({ids},true,true,true),select:(id,shift)=>choose(state.layer,id,shift)
 });
 await draw(true);
}
init().catch(e=>error(e.message));
