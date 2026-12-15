
// ═══════════════════════════════════════════════════════
// DATE GLOBALE
// ═══════════════════════════════════════════════════════
const D = window.__FIRES__
const JT = window.__JT__;
const MONTHS = ['Ian','Feb','Mar','Apr','Mai','Iun','Iul','Aug','Sep','Oct','Nov','Dec'];
const SRCC   = {MODIS:'#ff4d1c',SNPP:'#4cc9f0',NOAA20:'#06d6a0',NOAA21:'#ffd166'};
const MLABELS= {count:'Nr. detecții',frp_mean:'FRP mediu (MW)',frp_max:'FRP maxim (MW)',frp_sum:'Sumă FRP (MW)'};
const MUNITS = {count:' det',frp_mean:' MW',frp_max:' MW',frp_sum:' MW'};
const JUD_COLORS = ['#4cc9f0','#ffd166'];  // județ1=albastru, județ2=auriu

// Pregătim lookup rapid per județ
const JUD_LIST = [...new Set(__FIRES__.by_judet.map(j=>j.JUDET_CODE))].sort();
const JUD_NAMES = {};
__FIRES__.by_judet.forEach(j => JUD_NAMES[j.JUDET_CODE] = j.JUDET_NAME);

// ═══════════════════════════════════════════════════════
// UAT DATA (lazy)
// ═══════════════════════════════════════════════════════
const el=id=>document.getElementById(id);
const num=v=>v==null?'—':v.toLocaleString('ro-RO',{maximumFractionDigits:2});
const years=D.by_year_src.map(r=>r.YEAR);
const first=Math.min(...years), last=Math.max(...years);
let UAT_GEO=null,UAT_STATS=null,UAT_LOADING=null;
function loadUATData(){
  if(UAT_STATS)return Promise.resolve(true);
  if(UAT_LOADING)return UAT_LOADING;
  el('uatload').style.display='inline';
  UAT_LOADING=Promise.all(['uat.geojson','uat_stats.json'].map(async url=>{
    const response=await fetch(url,{cache:'no-cache'});
    if(!response.ok)throw Error('Fișiere UAT indisponibile');
    return response.json();
  })).then(([geo,stats])=>{
    if(stats.total!==D.kpis.total||geo.features.length!==3186)throw Error('Versiuni UAT incompatibile');
    UAT_GEO=geo; UAT_STATS=stats;
    populateUatJudSelect();
    el('uatload').style.display='none';
    if(SEL_JUD1)onJudetChange();
    return true;
  }).catch(e=>{
    el('uatload').textContent=e.message;
    el('scope').textContent='Date UAT indisponibile. Reîncarcă pagina pentru a reîncerca.';
    return false;
  }).finally(()=>{UAT_LOADING=null;});
  return UAT_LOADING;
}

function populateUatJudSelect() {
  const sel=document.getElementById('uat-jud');
  const codes=new Set();
  UAT_GEO.features.forEach(f=>{if(f.properties.cc)codes.add(f.properties.cc);});
  [...codes].sort().forEach(cc=>{
    const o=document.createElement('option'); o.value=cc; o.textContent=cc; sel.appendChild(o);
  });
}

// ═══════════════════════════════════════════════════════
// TABS
// ═══════════════════════════════════════════════════════
let MAP_INITED=false;
function switchTab(t) {
  document.querySelectorAll('.tab').forEach(el=>el.classList.toggle('active',el.id==='tab-'+t));
  document.querySelectorAll('.panel').forEach(el=>el.classList.toggle('active',el.id==='panel-'+t));
  window.CURRENT_TAB=t;
  if(t!=='map' && PLAYIV)togglePlay();
  if(t==='map'){
    if(!MAP_INITED){initMap();MAP_INITED=true;}
    MAP.invalidateSize();
  }
  if(t==='live'){if(!LIVE_INITED)initLiveMap();else LIVE_MAP.invalidateSize();}
  if(t==='charts')buildHeatmap();
  updateURLState();
}

// ═══════════════════════════════════════════════════════
// CHART DEFAULTS
// ═══════════════════════════════════════════════════════
Chart.defaults.animation=false;
Chart.defaults.color='#7a8fad';
Chart.defaults.borderColor='rgba(76,201,240,0.07)';
Chart.defaults.font.family="'Segoe UI',system-ui,sans-serif";
Chart.defaults.font.size=11;
const CC={};
const GC='rgba(76,201,240,0.07)';

// ═══════════════════════════════════════════════════════
// FILTRE GLOBALE
// ═══════════════════════════════════════════════════════
let F={yf:first,yt:last,src:'ALL',dn:'ALL'};
let SEL_JUD1='', SEL_JUD2='', SEL_UAT='';

function initSelects() {
  const ys=[...new Set(D.by_year_src.map(r=>r.YEAR))].sort();
  ['f-yf','f-yt'].forEach(id=>{
    const s=document.getElementById(id);
    ys.forEach(y=>s.insertAdjacentHTML('beforeend',`<option value="${y}">${y}</option>`));
  });
  document.getElementById('f-yf').value=2000;
  document.getElementById('f-yt').value=Math.max(...ys);
  ['f-yf','f-yt','f-src','f-dn'].forEach(id=>
    document.getElementById(id).addEventListener('change',applyFilters));

  // Populăm selectoarele de județe
  const j1=document.getElementById('j-sel1'), j2=document.getElementById('j-sel2');
  JUD_LIST.forEach(code=>{
    const name=JUD_NAMES[code]||code;
    j1.insertAdjacentHTML('beforeend',`<option value="${code}">${name}</option>`);
    j2.insertAdjacentHTML('beforeend',`<option value="${code}">${name}</option>`);
  });
}

function resetFilters() {
  document.getElementById('f-yf').value=2000;
  document.getElementById('f-yt').value=Math.max(...D.by_year_src.map(r=>r.YEAR));
  ['f-src','f-dn'].forEach(id=>document.getElementById(id).value='ALL');
  clearJudet();
  applyFilters();
}

function applyFilters(event){
  const id=event?.target.id;
  if(id==='f-src'&&el(id).value!=='ALL')el('f-dn').value='ALL';
  if(id==='f-dn'&&el(id).value!=='ALL')el('f-src').value='ALL';
  if(+el('f-yt').value<+el('f-yf').value){
    const from=el('f-yf').value;
    el('f-yf').value=el('f-yt').value;
    el('f-yt').value=from;
  }
  F={yf:+el('f-yf').value,yt:+el('f-yt').value,src:el('f-src').value,dn:el('f-dn').value};
  if(SEL_JUD1&&!unrestrictedSource())clearJudet();
  else updateCharts();
}

function onJudetChange() {
  SEL_JUD1=document.getElementById('j-sel1').value;
  SEL_JUD2=document.getElementById('j-sel2').value;
  SEL_UAT='';
  if(!SEL_JUD1 && SEL_JUD2){SEL_JUD1=SEL_JUD2;el('j-sel1').value=SEL_JUD1;}
  if(SEL_JUD1===SEL_JUD2)SEL_JUD2=el('j-sel2').value='';
  if(SEL_JUD1)F.src=F.dn=el('f-src').value=el('f-dn').value='ALL';
  if(SEL_JUD1&&!UAT_STATS&&!UAT_LOADING)loadUATData();
  const cb=document.getElementById('compare-badge');
  cb.style.display=SEL_JUD1&&SEL_JUD2?'inline':'none';

  // Populăm UAT-uri din județul 1
  const uatFgrp=document.getElementById('uat-fgrp');
  const uatSel=document.getElementById('j-uat');
  if(SEL_JUD1&&!SEL_JUD2&&UAT_STATS){
    uatFgrp.style.display='flex';
    uatSel.innerHTML='<option value="">— toate UAT-urile —</option>';
    const uats=UAT_STATS.by_uat.filter(u=>u.UAT_CC===SEL_JUD1).sort((a,b)=>b.count-a.count);
    uats.forEach(u=>{uatSel.insertAdjacentHTML('beforeend',`<option value="${u.UAT_SIRUTA}">${u.UAT_NAME}</option>`);});
  } else {
    uatFgrp.style.display='none';
    uatSel.innerHTML='<option value="">— toate UAT-urile —</option>';
  }

  updateCharts();
}

function onUATSelectChange() {
  SEL_UAT=document.getElementById('j-uat').value;
  updateCharts();
}

function clearJudet() {
  SEL_JUD1=''; SEL_JUD2=''; SEL_UAT='';
  document.getElementById('j-sel1').value='';
  document.getElementById('j-sel2').value='';
  document.getElementById('j-uat').value='';
  document.getElementById('uat-fgrp').style.display='none';
  document.getElementById('compare-badge').style.display='none';
  document.getElementById('jud-stats').style.display='none';
  updateCharts();
}

// ═══════════════════════════════════════════════════════
// HELPERS DATE JUDEȚ
// ═══════════════════════════════════════════════════════
function fYears() { return D.by_year_src.filter(r=>r.YEAR>=F.yf&&r.YEAR<=F.yt); }
// Returnează seria anuală per județ (filtrată pe interval ani)
function getJudYearSeries(code) {
  const src = __FIRES__.judet_year;
  return src
    .filter(r=>r.JUDET_CODE===code&&r.YEAR>=F.yf&&r.YEAR<=F.yt)
}

// Returnează seria lunară per județ
function getJudMonthSeries(code) {
  return JT.by_jud_month.filter(r=>r.JUDET_CODE===code).sort((a,b)=>a.MONTH-b.MONTH);
}

// Returnează heatmap per județ
// Returnează DOY per județ
function getJudDOY(code) {
  return SEASON.by_jud_doy.filter(r=>r.JUDET_CODE===code).sort((a,b)=>a.DECADE-b.DECADE);
}

const unrestrictedSource=()=>F.src==='ALL'&&F.dn==='ALL';
const unrestricted=()=>!SEL_JUD1&&unrestrictedSource();
const fullSpan=()=>F.yf===first&&F.yt===last;
const unit=()=>UAT_STATS?.by_uat.find(r=>r.UAT_SIRUTA===SEL_UAT);
const selectedRows=cc=>SEL_UAT?UAT_STATS.uat_year.filter(r=>r.UAT_SIRUTA===SEL_UAT&&r.YEAR>=F.yf&&r.YEAR<=F.yt):getJudYearSeries(cc);
const sum=(a,key)=>a.reduce((s,r)=>s+r[key],0);
function sourceCount(r,key){return r.YEAR<D.by_year_src.find(x=>x[key]>0)?.YEAR?null:r[key];}
function annualCount(r){
  if(F.dn!=='ALL')return D.daynight.find(q=>q.YEAR===r.YEAR)[F.dn];
  if(F.src!=='ALL')return sourceCount(r,F.src);
  return Object.keys(SRCC).reduce((s,k)=>s+r[k],0);
}
function monthCounts(){
  const rows=SEL_JUD1?[SEL_JUD1,SEL_JUD2].filter(Boolean).flatMap(getJudMonthSeries):
    D.heatmap.filter(r=>r.YEAR>=F.yf&&r.YEAR<=F.yt);
  const a=Array(12).fill(null);
  rows.forEach(r=>a[r.MONTH-1]+=r.count);
  return a;
}
function combine(rows){
  if(!rows.length)return {};
  const count=sum(rows,'count');
  const frp_max=rows.every(r=>r.frp_max!=null)?Math.max(...rows.map(r=>r.frp_max)):null;
  const frp_sum=rows.every(r=>r.frp_sum!=null)?sum(rows,'frp_sum'):null;
  return {count,frp_max,frp_sum,frp_mean:frp_sum==null?null:frp_sum/count};
}
function summary(){
  const codes=[SEL_JUD1,SEL_JUD2].filter(Boolean);
  const rows=codes.flatMap(selectedRows);
  const annual=fYears().map(r=>{
    const a=rows.filter(q=>q.YEAR===r.YEAR);
    return {year:r.YEAR,count:codes.length?(a.length?sum(a,'count'):null):annualCount(r)};
  });
  const peak=annual.reduce((best,r)=>r.count>0&&r.count>(best?.count||0)?r:best,null);
  const total=annual.some(r=>r.count!=null)?sum(annual,'count'):null;
  const monthly=unrestricted()||(SEL_JUD1&&!SEL_UAT&&fullSpan())?monthCounts():[];
  const maxMonth=Math.max(...monthly);
  const dn=D.daynight.filter(r=>r.YEAR>=F.yf&&r.YEAR<=F.yt);
  const night=unrestricted()&&total?100*sum(dn,'N')/total:null;
  let frp={};
  if(unrestrictedSource()){
    if(fullSpan())frp=combine(SEL_UAT?[unit()]:D.by_judet.filter(r=>!codes.length||codes.includes(r.JUDET_CODE)));
    else if(codes.length)frp=combine(rows);
    else frp=combine(D.frp_year.filter(r=>r.year>=F.yf&&r.year<=F.yt)
      .map(r=>({...r,count:annual.find(x=>x.year===r.year).count})));
  }
  return {annual,total,peak,monthly,night,frp,month:maxMonth>0?monthly.indexOf(maxMonth):null};
}
function updateKPIs(){
  const {total,peak,month,monthly,night,frp}=summary();
  const scope=SEL_UAT?unit().UAT_NAME:[SEL_JUD1,SEL_JUD2].filter(Boolean).map(c=>JUD_NAMES[c]).join(' + ');
  el('k-tot').textContent=num(total);
  el('k-tots').textContent=[scope,F.yf+'–'+F.yt].join(' ');
  el('k-peak').textContent=peak?.year??'—';
  el('k-peaks').textContent=peak?num(peak.count)+' det.':'';
  el('k-fmax').textContent=num(frp.frp_max);
  el('k-fmed').textContent=num(frp.frp_mean);
  el('k-night').textContent=night==null?'—':night.toFixed(1)+'%';
  el('k-mon').textContent=MONTHS[month]||'—';
  el('k-mons').textContent=month==null?'':num(monthly[month])+' det.';
  el('fstatus').textContent=total==null?'Fără date':num(total)+' înregistrări · '+(100*total/D.kpis.total).toFixed(2)+'% din arhivă';
}
function updateJudetStats(){
  el('jud-stats').style.display=SEL_JUD1&&!SEL_JUD2&&!SEL_UAT?'block':'none';
  if(!SEL_JUD1||SEL_JUD2||SEL_UAT)return;
  const totals=JUD_LIST.map(code=>fullSpan()?D.by_judet.find(r=>r.JUDET_CODE===code):combine(getJudYearSeries(code)));
  const selected=totals[JUD_LIST.indexOf(SEL_JUD1)];
  el('jud-stats-title').textContent=JUD_NAMES[SEL_JUD1]+' · '+F.yf+'–'+F.yt+' · comparație cu media județelor cu date';
  const observations=getJudYearSeries(SEL_JUD1);
  const mid=sum(observations,'YEAR')/observations.length;
  const ss=observations.reduce((v,r)=>v+(r.YEAR-mid)**2,0);
  const slope=observations.reduce((v,r)=>v+(r.YEAR-mid)*r.count,0)/ss;
  el('jud-trend-badge').textContent=ss?'Pantă descriptivă · '+num(slope)+' det./an · '+observations.length+' ani cu date':'Pantă indisponibilă';
  el('jud-stats-grid').innerHTML=Object.keys(MLABELS).map(key=>{
    const rows=totals.filter(r=>r[key]!=null);
    const mean=rows.length?sum(rows,key)/rows.length:null;
    return `<div class="jstat"><div class="jstat-label">${MLABELS[key]}</div>
      <div class="jstat-val">${num(selected[key])}</div>
      <div class="jstat-cmp">Media (${rows.length}) · ${num(mean)}</div></div>`;
  }).join('');
}

function buildYearChart() {
  const subEl=document.getElementById('cy-sub');
  const legEl=document.getElementById('cy-leg');

  if(SEL_JUD1) {
    const ys = []; for(let y = F.yf; y <= F.yt; y++) ys.push(y);
    const ds=[];
    
    [SEL_JUD1,SEL_JUD2].filter(Boolean).forEach((code,ci)=>{
      const series = selectedRows(code);
      const byYear={}; series.forEach(r=>byYear[r.YEAR]=r.count);
      
      ds.push({
        label:SEL_UAT?unit().UAT_NAME:JUD_NAMES[code],
        data:ys.map(y => byYear[y] ?? null),
        borderColor:JUD_COLORS[ci],backgroundColor:JUD_COLORS[ci]+'33',
        borderWidth:2,pointRadius:3,tension:.3,fill:false,order:1,
      });
      
    });
    subEl.textContent=SEL_JUD2?'comparație detecții pe an':'detecții pe an · gol = fără date';
    legEl.innerHTML='';
    if(CC.y)CC.y.destroy();
    CC.y=new Chart(document.getElementById('cy'),{type:'line',data:{labels:ys,datasets:ds},
      options:{responsive:true,interaction:{mode:'index',intersect:false},
        plugins:{legend:{labels:{color:'#7a8fad',boxWidth:12,padding:10}}},
        scales:{x:{grid:{color:GC}},y:{grid:{color:GC},ticks:{callback:v=>v>=1000?(v/1000).toFixed(0)+'k':v}}}}});
  } else {
    const rows=fYears(),yrs=rows.map(r=>r.YEAR);
    const fmap={};D.frp_year.forEach(r=>fmap[r.year]=r.frp_mean);
    const ds=Object.keys(SRCC).filter(s=>F.src==='ALL'||F.src===s).map(s=>({
      label:s,data:rows.map(r=>sourceCount(r,s)),
      backgroundColor:hexA(SRCC[s],.65),borderColor:SRCC[s],
      borderWidth:1,borderRadius:3,stack:'a',order:2,
    }));
    if(F.dn!=='ALL')ds.splice(0,ds.length,{label:F.dn==='D'?'Zi':'Noapte',data:rows.map(annualCount),backgroundColor:'#4cc9f0'});
    if(unrestricted())ds.push({label:'FRP mediu',data:yrs.map(y=>fmap[y]??null),type:'line',
      borderColor:'rgba(255,140,66,.85)',backgroundColor:'transparent',
      borderWidth:2,pointRadius:2,pointBackgroundColor:'#ff8c42',
      tension:.3,yAxisID:'yF',order:1});
    subEl.textContent=unrestricted()?'Detecții pe produs · FRP mediu (MW) unde este disponibil · goluri înaintea primei observații':'Detecții · '+(F.src!=='ALL'?F.src:F.dn==='D'?'Zi':'Noapte');
    legEl.innerHTML='';
    if(CC.y)CC.y.destroy();
    CC.y=new Chart(document.getElementById('cy'),{type:'bar',data:{labels:yrs,datasets:ds},
      options:{responsive:true,interaction:{mode:'index',intersect:false},
        plugins:{legend:{display:true},tooltip:{callbacks:{label:c=>` ${c.dataset.label}: ${c.parsed.y!=null?c.parsed.y.toLocaleString('ro-RO'):'—'}`}}},
        scales:{x:{stacked:true,grid:{color:GC}},
          y:{stacked:true,grid:{color:GC},ticks:{callback:v=>v>=1000?(v/1000).toFixed(0)+'k':v}},
          yF:{position:'right',grid:{drawOnChartArea:false},ticks:{color:'rgba(255,140,66,.8)'}}}}});
  }
}

// ═══════════════════════════════════════════════════════
// CHART: HEATMAP LUNAR (canvas manual — full width)
// ═══════════════════════════════════════════════════════
function buildHeatmap() {
  const cvs=document.getElementById('chm'),ctx=cvs.getContext('2d');
  if(!unrestricted())return;
  const ys=fYears().map(r=>r.YEAR), hdata={};
  D.heatmap.filter(r=>ys.includes(r.YEAR)).forEach(r=>hdata[r.YEAR+'-'+r.MONTH]=r.count);
  const vals=Object.values(hdata),mx=vals.length?Math.max(...vals):1;
  const W=Math.floor(cvs.parentElement.clientWidth-2*parseFloat(getComputedStyle(cvs.parentElement).paddingLeft))||1000;
  const PL=36,PT=22,PR=10,PB=30;
  const cW=Math.max(10,(W-PL-PR)/12-6);
  const nY=ys.length;
    const cH=Math.max(12,Math.min(22,(Math.max(200,nY*16)-PT-PB)/nY));
  cvs.width=W; cvs.height=PT+nY*(cH+2)+PB+30;
  ctx.clearRect(0,0,cvs.width,cvs.height);
  ctx.font='12px Segoe UI,sans-serif'; ctx.fillStyle='#7a8fad'; ctx.textAlign='center';
  MONTHS.forEach((m,i)=>ctx.fillText(m,PL+i*(cW+2)+cW/2,PT-4));
  ys.forEach((yr,yi)=>{
    const y=PT+yi*(cH+2);
    ctx.textAlign='right'; ctx.font='11px Segoe UI,sans-serif'; ctx.fillStyle='#7a8fad';
    ctx.fillText(yr,PL-4,y+cH/2+4);
    for(let m=1;m<=12;m++){
      const v=hdata[yr+'-'+m];
      ctx.fillStyle=v==null?'#657081':fireHex(v/mx);
      ctx.beginPath(); ctx.roundRect(PL+(m-1)*(cW+2),y,cW,cH,2); ctx.fill();
    }
  });
  // Legenda
  const lgW=12*(cW+2)-2;
  const lg=ctx.createLinearGradient(PL,0,PL+lgW,0);
  palette.forEach(([t,c])=>lg.addColorStop(t,c));
  ctx.fillStyle=lg; ctx.beginPath(); ctx.roundRect(PL,cvs.height-30,lgW,7,3); ctx.fill();
  ctx.font='11px Segoe UI'; ctx.fillStyle='#7a8fad';
  ctx.textAlign='left'; ctx.fillText('0',PL,cvs.height-5);
  ctx.textAlign='right'; ctx.fillText(mx.toLocaleString('ro-RO'),PL+lgW,cvs.height-5);
  const mtt=document.getElementById('mtt');
  cvs.onmousemove=e=>{
    const r=cvs.getBoundingClientRect();
    const mi=Math.floor(((e.clientX-r.left)*cvs.width/r.width-PL)/(cW+2)), yi2=Math.floor(((e.clientY-r.top)*cvs.height/r.height-PT)/(cH+2));
    if(mi>=0&&mi<12&&yi2>=0&&yi2<ys.length){
      mtt.style.display='block'; mtt.style.left=(e.clientX+12)+'px'; mtt.style.top=(e.clientY-8)+'px';
      const cnt=hdata[ys[yi2]+'-'+(mi+1)]?.toLocaleString('ro-RO')??'Fără date ·';
      mtt.innerHTML=`<b>${MONTHS[mi]} ${ys[yi2]}</b><br>${cnt} detecții`;
    } else mtt.style.display='none';
  };
  cvs.onmouseleave=()=>mtt.style.display='none';
}

// ═══════════════════════════════════════════════════════
// CHART: DISTRIBUȚIE LUNARĂ
// ═══════════════════════════════════════════════════════
function buildMonthChart() {
  const titleEl=document.getElementById('cm-title');
  let ds=[];

  if(SEL_JUD1) {
    const codes=[SEL_JUD1,SEL_JUD2].filter(Boolean);
    codes.forEach((code,ci)=>{
      const ms=getJudMonthSeries(code);
      const byM={}; ms.forEach(r=>byM[r.MONTH]=r.count);
      ds.push({
        label:SEL_UAT?unit().UAT_NAME:JUD_NAMES[code],
        data:Array.from({length:12},(_,i)=>byM[i+1]||0),
        backgroundColor:hexA(JUD_COLORS[ci],.5),borderColor:JUD_COLORS[ci],
        borderWidth:1.5,borderRadius:3,
      });
    });
    titleEl.textContent=SEL_JUD2?'Distribuție lunară — comparație':'Distribuție lunară — '+JUD_NAMES[SEL_JUD1];
  } else {
    const ma=monthCounts();

    ds=[{label:'Detecții',data:ma,
      backgroundColor:ma.map((_,i)=>i===2?'rgba(255,209,102,.65)':i>=6&&i<=9?'rgba(255,77,28,.6)':'rgba(76,201,240,.4)'),
      borderColor:ma.map((_,i)=>i===2?'#ffd166':i>=6&&i<=9?'#ff4d1c':'#4cc9f0'),
      borderWidth:1,borderRadius:3}];
    titleEl.textContent='Distribuție lunară (național)';
  }

  if(CC.m)CC.m.destroy();
  CC.m=new Chart(document.getElementById('cm'),{type:'bar',data:{labels:MONTHS,datasets:ds},
    options:{responsive:true,
      plugins:{legend:{display:!!SEL_JUD1,labels:{color:'#7a8fad',boxWidth:10,padding:8}}},
      scales:{x:{grid:{color:GC}},y:{grid:{color:GC},ticks:{callback:v=>v>=1000?(v/1000).toFixed(0)+'k':v}}}}});
}

// ═══════════════════════════════════════════════════════
// CHART: SEZONALITATE (polar-like bar radial)
// ═══════════════════════════════════════════════════════
function buildSezonChart() {
  const titleEl=document.getElementById('csz-title');
  // Labels: 36 decade → etichete lunare la fiecare 3
  const labels=Array.from({length:36},(_,i)=>String(i+1));
  const natCounts=Array(36).fill(0);
  SEASON.nat_doy.forEach(r=>{if(r.DECADE>=0&&r.DECADE<36)natCounts[r.DECADE]=r.count;});
  const natMax=Math.max(...natCounts,1);
  const ds=[];

  // Media națională (mereu vizibilă)
  ds.push({
    label:'Total național istoric',
    data:natCounts,
    backgroundColor:'rgba(122,143,173,.25)',
    borderColor:'rgba(122,143,173,.5)',
    borderWidth:1,borderRadius:2,order:2,
  });

  if(SEL_JUD1) {
    const codes=[SEL_JUD1,SEL_JUD2].filter(Boolean);
    codes.forEach((code,ci)=>{
      const doyData=getJudDOY(code);
      const counts=Array(36).fill(0);
      doyData.forEach(r=>{if(r.DECADE>=0&&r.DECADE<36)counts[r.DECADE]=r.count;});
      ds.push({
        label:SEL_UAT?unit().UAT_NAME:JUD_NAMES[code],
        data:counts,
        backgroundColor:hexA(JUD_COLORS[ci],.55),
        borderColor:JUD_COLORS[ci],
        borderWidth:1.5,borderRadius:2,order:1,
      });
    });
    titleEl.textContent='Sezonalitate — '+JUD_NAMES[SEL_JUD1]+(SEL_JUD2?' vs '+JUD_NAMES[SEL_JUD2]:'');
  } else {
    titleEl.textContent='Sezonalitate istorică · total național';
  }

  if(CC.sz)CC.sz.destroy();
  CC.sz=new Chart(document.getElementById('csz'),{type:'bar',data:{labels,datasets:ds},
    options:{responsive:true,
      plugins:{legend:{labels:{color:'#7a8fad',boxWidth:10,padding:8}}},
      scales:{x:{grid:{color:GC},ticks:{maxRotation:0}},
        y:{grid:{color:GC},ticks:{callback:v=>v>=1000?(v/1000).toFixed(0)+'k':v}}}}});
}

// ═══════════════════════════════════════════════════════
// CHART: ZI vs NOAPTE
// ═══════════════════════════════════════════════════════
function buildDNChart() {
  const rows=D.daynight.filter(r=>r.YEAR>=F.yf&&r.YEAR<=F.yt);
  if(CC.dn)CC.dn.destroy();
  CC.dn=new Chart(document.getElementById('cdn'),{type:'bar',
    data:{labels:rows.map(r=>r.YEAR),datasets:[
      {label:'Zi',data:rows.map(r=>F.dn==='N'?null:r.D),backgroundColor:'rgba(255,209,102,.6)',borderColor:'#ffd166',borderWidth:1,borderRadius:3,stack:'a'},
      {label:'Noapte',data:rows.map(r=>F.dn==='D'?null:r.N),backgroundColor:'rgba(76,201,240,.45)',borderColor:'#4cc9f0',borderWidth:1,borderRadius:3,stack:'a'}
    ]},
    options:{responsive:true,plugins:{legend:{labels:{color:'#7a8fad',boxWidth:10,padding:8}}},
      scales:{x:{stacked:true,grid:{color:GC}},y:{stacked:true,grid:{color:GC},ticks:{callback:v=>v>=1000?(v/1000).toFixed(0)+'k':v}}}}});
}

// ═══════════════════════════════════════════════════════
// CHART: FRP HIST
// ═══════════════════════════════════════════════════════
function buildFRPChart() {
  const bins=D.frp_hist.map(r=>r.bin),cnts=D.frp_hist.map(r=>r.count),mx=Math.max(...cnts);
  if(CC.frp)CC.frp.destroy();
  CC.frp=new Chart(document.getElementById('cfrp'),{type:'bar',
    data:{labels:bins,datasets:[{label:'Detecții',data:cnts,
      backgroundColor:cnts.map(v=>{const t=v/mx;return `rgba(${Math.round(255*t)},${Math.round(77+88*(1-t))},${Math.round(28+180*(1-t))},.75)`}),
      borderColor:'#ff8c42',borderWidth:1,borderRadius:3}]},
    options:{responsive:true,plugins:{legend:{display:false}},
      scales:{x:{grid:{color:GC}},y:{grid:{color:GC},ticks:{callback:v=>v>=1000?(v/1000).toFixed(0)+'k':v}}}}});
}

// ═══════════════════════════════════════════════════════
// CHART: CONFIDENCE
// ═══════════════════════════════════════════════════════
function buildConfChart() {
  const CONF_LABELS = { 'h': 'High', 'n': 'Nominal', 'l': 'Low' };
  const bins = D.conf_dist.map(r => CONF_LABELS[r.conf] || r.conf);
  const cnts = D.conf_dist.map(r => r.count);
  if(CC.conf) CC.conf.destroy();
  CC.conf = new Chart(document.getElementById('cconf'), {
    type: 'bar',
    data: {
      labels: bins,
      datasets: [{
        label: 'Detecții',
        data: cnts,
        backgroundColor: ['rgba(6,214,160,.6)', 'rgba(255,140,66,.65)', 'rgba(226,75,74,.6)'],
        borderColor: ['#06d6a0', '#ff8c42', '#e24b4a'],
        borderWidth: 1,
        borderRadius: 3
      }]
    },
    options: {
      responsive: true,
      plugins: { legend: { display: false } },
      scales: {
        x: { grid: { color: GC } },
        y: { grid: { color: GC }, ticks: { callback: v => v >= 1000 ? (v/1000).toFixed(0)+'k' : v } }
      }
    }
  });
}

// ═══════════════════════════════════════════════════════
// TABLE: TOP 20 FRP
// ═══════════════════════════════════════════════════════
function buildTable() {
  const mF=D.top_frp[0].FRP;

  document.getElementById('ttbl').innerHTML=
    '<thead><tr><th>#</th><th>Dată</th><th>Coordonate</th><th>FRP (MW)</th><th>Brightness</th><th>Sursă</th><th>Județ</th><th>Moment</th></tr></thead><tbody>'+
    D.top_frp.map((r,i)=>`<tr>
      <td style="color:var(--muted)">${i+1}</td><td>${r.ACQ_DATE}</td>
      <td style="font-size:.62rem;color:var(--muted)">${r.LATITUDE.toFixed(3)}°N ${r.LONGITUDE.toFixed(3)}°E</td>
      <td><b style="color:var(--accent2)">${r.FRP.toLocaleString('ro-RO',{maximumFractionDigits:1})}</b><span class="fbar2" style="width:${(r.FRP/mF*50).toFixed(0)}px"></span></td>
      <td>${r.BRIGHTNESS.toFixed(1)} K</td>
      <td style="font-size:.65rem;color:var(--muted)">${r.SOURCE}/${r.SATELLITE}</td>
      <td style="font-size:.65rem">${r.JUDET_NAME||'—'}</td>

      <td style="color:var(--muted)">${r.DAYNIGHT==='D'?'☀ Zi':'🌙 Noapte'}</td>
    </tr>`).join('')+'</tbody>';
}

// ═══════════════════════════════════════════════════════
// UPDATE ALL CHARTS
// ═══════════════════════════════════════════════════════
function updateCharts(){
  updateKPIs();updateJudetStats();buildYearChart();
  for(const [id,ok,render] of [
    ['chm',unrestricted(),buildHeatmap],
    ['cm',unrestricted()||(SEL_JUD1&&!SEL_UAT&&fullSpan()),buildMonthChart],
    ['csz',!SEL_UAT&&unrestrictedSource()&&fullSpan(),buildSezonChart],
    ['cdn',!SEL_JUD1&&F.src==='ALL',buildDNChart]]){
    const c=el(id), card=c.closest('.card');
    card.querySelector('.unavailable')?.remove();
    card.querySelector('button').disabled=!ok;
    c.style.display=ok?'block':'none';
    if(ok)render();
    else {
      if(id==='cm')el('cm-title').textContent='Distribuție lunară';
      if(id==='csz')el('csz-title').textContent='Sezonalitate istorică';
      card.insertAdjacentHTML('beforeend','<div class="unavailable">Defalcare indisponibilă pentru selecția curentă.</div>');
    }
  }
  updateURLState();
}

function exportChart(canvasId, filename) {
  const chart=Object.values(CC).find(c=>c.canvas&&c.canvas.id===canvasId);
  if(!chart) return;
  exportCanvas(canvasId,filename);
}
function exportCanvas(canvasId, filename) {
  const cvs=document.getElementById(canvasId);
  if(!cvs) return;
  const a=document.createElement('a');
  a.href=cvs.toDataURL('image/png',1); a.download=filename+'.png'; a.click();
}

// ═══════════════════════════════════════════════════════
// MAP HELPERS
// ═══════════════════════════════════════════════════════
function mVal(r,m){return r?.[m]??null;}
function fmtVal(v,m){return v==null?'—':num(v)+(MUNITS[m]||'');}
function fireHex(t) {
  const stops=[[0,[26,37,64]],[.15,[120,20,10]],[.4,[255,77,28]],[.7,[255,140,66]],[1,[255,209,102]]];
  for(let i=1;i<stops.length;i++){
    if(t<=stops[i][0]){
      const f=(t-stops[i-1][0])/(stops[i][0]-stops[i-1][0]),a=stops[i-1][1],b=stops[i][1];
      return '#'+[0,1,2].map(j=>Math.round(a[j]+(b[j]-a[j])*f).toString(16).padStart(2,'0')).join('');
    }
  }
  return '#ffd166';
}
function hexA(h,a){
  const r=parseInt(h.slice(1,3),16),g=parseInt(h.slice(3,5),16),b=parseInt(h.slice(5,7),16);
  return `rgba(${r},${g},${b},${a})`;
}
const palette=[[0,'#1a2540'],[.15,'#78140a'],[.4,'#ff4d1c'],[.7,'#ff8c42'],[1,'#ffd166']];
const layers={heat:'Heatmap relativ',grid:'Grilă 0,1°',points:'Centre celule',uat:'UAT',choro:'Județe'};
let MAP,HLAYER,GLAYER,CLAYER,PLAYER,UALAYER,PLAYIV=null;
let ALAYER='heat',TMODE='all',ready=false,revision=0;
const getMetric=()=>el('m-metric').value;
const year=()=>+el('yslider').value;
function updateURLState(){
  if(!ready)return;
  const params=new URLSearchParams({tab:window.CURRENT_TAB,layer:ALAYER,metric:getMetric(),tmode:TMODE});
  if(TMODE==='year')params.set('y',year());
  for(const [k,v] of Object.entries({j1:SEL_JUD1,j2:SEL_JUD2,uat:SEL_UAT,ujud:el('uat-jud').value,
    yf:F.yf,yt:F.yt,src:F.src,dn:F.dn})){
    if(v&&v!=='ALL')params.set(k,v);
  }
  history.replaceState({},'',location.pathname+'?'+params);
}
function baseMap(map){
  map.createPane('base');
  map.getPane('base').style.zIndex=250;
  const borders=L.geoJSON(JGJ,{pane:'base',interactive:false,style:{color:'#6285a2',weight:1,opacity:.85,fillColor:'#29465d',fillOpacity:.35}}).addTo(map);
  L.control.attribution({prefix:false}).addAttribution('NASA FIRMS · limite geo-spatial.org').addTo(map);
  map.fitBounds(borders.getBounds(),{padding:[10,10]});
  return borders.getBounds();
}
let country;
function initMap(){
  MAP=L.map('map',{zoomSnap:.25,minZoom:4,maxZoom:14,attributionControl:false,preferCanvas:true});
  country=baseMap(MAP);
  setLayer(ALAYER);
}
function getGridData(){return TMODE==='year'?D.grid_time.filter(r=>r.YEAR===year()):D.grid;}
function getJudetData(){return TMODE==='year'?D.judet_year.filter(r=>r.YEAR===year()):D.by_judet;}
function getUatDataFiltered(code){
  if(!UAT_STATS)return [];
  const all=UAT_STATS.by_uat;
  if(TMODE==='all')return all.filter(r=>!code||r.UAT_CC===code);
  const names=new Map(all.map(r=>[r.UAT_SIRUTA,r.UAT_NAME]));
  return UAT_STATS.uat_year.filter(r=>r.YEAR===year()&&(!code||r.UAT_CC===code))
    .map(r=>({...r,UAT_NAME:names.get(r.UAT_SIRUTA)}));
}
function setLayer(n){
  const leaving=ALAYER==='uat'&&n!=='uat'&&el('uat-jud').value;
  ALAYER=n;
  Object.keys(layers).forEach(k=>el('lb-'+k).classList.toggle('active',n===k));
  el('jud-grp').style.display=n==='uat'?'flex':'none';
  el('jud-sep').style.display=n==='uat'?'block':'none';
  el('map').classList.toggle('positron',n==='uat'||n==='choro');
  if(leaving)MAP.fitBounds(country,{animate:false});
  if(n==='uat'&&el('uat-jud').value&&UAT_STATS)onUatJudChange();
  else refreshMap();
}
function gradient(){
  return ALAYER==='heat'?[[0,'#1a2540'],[.3,'#ff4d1c'],[.6,'#ff8c42'],[1,'#ffd166']]:palette;
}
function legend(mx,m){
  const heat=ALAYER==='heat';
  el('leg-min').textContent=heat?'Slab':fmtVal(0,m);
  el('leg-mid').textContent=heat?'Semnal relativ':fmtVal(mx/4,m);
  el('leg-max').textContent=heat?'Puternic':fmtVal(mx,m);
  el('map-lgrad').style.background='linear-gradient(90deg,'+gradient().map(([t,c])=>c+' '+t*100+'%').join(',')+')';
  el('map-note').textContent=heat?'Pondere √(valoare/maxim) pe centre de celule · rază 18 px · depinde de zoom · fără unitate de densitate':
    'Scară √(valoare/maxim) · gri sau gol = fără date'+(ALAYER==='points'?' · rază 1–13 px':'');
}
async function refreshMap(){
  const id=++revision;
  MAP.closePopup();
  [HLAYER,GLAYER,CLAYER,PLAYER,UALAYER].forEach(l=>{if(l)MAP.removeLayer(l);});
  HLAYER=GLAYER=CLAYER=PLAYER=UALAYER=null;
  el('itext').textContent='Selectează o zonă sau un rând din clasament.';
  el('rlist').replaceChildren();
  el('slider-wrap').style.display=TMODE==='year'?'block':'none';
  el('syear').textContent=year();
  el('scnt').textContent=num(annualCount(D.by_year_src.find(r=>r.YEAR===year())))+' det. național';
  const btn=document.querySelector('[onclick="exportMap()"]');
  btn.disabled=true;
  if(ALAYER==='uat'&&!UAT_STATS){
    const ok=await loadUATData();
    if(!ok||id!==revision)return;
  }
  const data=ALAYER==='uat'?getUatDataFiltered(el('uat-jud').value):ALAYER==='choro'?getJudetData():getGridData();
  const sel=el('m-metric');
  for(const o of sel.options)o.disabled=o.value!=='count'&&(!data.length||data.some(r=>r[o.value]==null));
  const missing=sel.selectedOptions[0].disabled;
  if(missing)sel.value='count';
  const m=getMetric();
  el('metric-note').textContent=missing?'FRP indisponibil · se afișează numărul de detecții':
    [...sel.options].some(o=>o.disabled)?'Opțiunile inactive nu au date complete':'';
  const mx=data.length?Math.max(...data.map(r=>r[m])):0;
  legend(mx,m);
  if(!data.length){
    el('map-note').textContent='Fără date pentru această selecție';
    for(const id of ['leg-min','leg-mid','leg-max'])el(id).textContent='—';
    el('map-lgrad').style.background='#78838e';
  }
  ({heat:buildHeatLayer,grid:buildGridLayer,points:buildPointsLayer,uat:buildUatLayer,choro:buildChoroLayer})[ALAYER](m);
  buildRank();
  updateURLState();
  btn.disabled=!data.length;
}
function onMetricChange(){refreshMap();}
function buildHeatLayer(m){
  const rows=getGridData(),mx=Math.max(...rows.map(r=>r[m]),0);
  if(!mx)return;
  HLAYER=L.heatLayer(rows.filter(r=>r[m]>0).map(r=>[r.LAT_BIN??r.LAT2,r.LON_BIN??r.LON2,Math.sqrt(r[m]/mx)]),
    {radius:18,blur:20,minOpacity:.015,maxZoom:8,gradient:Object.fromEntries(gradient())}).addTo(MAP);
}

function buildGridLayer(m){
  const data=getGridData(),vals=data.map(r=>mVal(r,m)),mx=Math.max(...vals,0)||1;
  const step=.1,layers=[];
  data.forEach(r=>{
    const v=mVal(r,m);if(v==null)return;
    const t=Math.sqrt(v/mx),lat=r.LAT_BIN||r.LAT2,lon=r.LON_BIN||r.LON2;
    const rect=L.rectangle([[lat-step/2,lon-step/2],[lat+step/2,lon+step/2]],
      {color:'transparent',fillColor:fireHex(t),fillOpacity:.84,weight:0});
    rect.bindTooltip(`${MLABELS[m]} · ${fmtVal(v,m)}`,{sticky:true});
    rect.on('click',()=>showCellInfo(r));layers.push(rect);
  });
  GLAYER=L.layerGroup(layers).addTo(MAP);

}

function buildChoroLayer(m){
  const jd=getJudetData(),lk={};jd.forEach(j=>lk[j.JUDET_CODE]=j);
  const vals=jd.map(j=>mVal(j,m)),mx=Math.max(...vals,0)||1;
  CLAYER=L.geoJSON(JGJ,{
    style:f=>{const row=lk[f.properties.code],v=row?mVal(row,m):0,t=Math.sqrt(v/mx);
      return{color:'rgba(76,201,240,.3)',weight:1,fillColor:row?fireHex(t):'#78838e',fillOpacity:.86};},
    onEachFeature:(f,layer)=>{
      const row=lk[f.properties.code];
      layer.bindTooltip(row?`<b>${row.JUDET_NAME}</b><br>${MLABELS[m]} · ${fmtVal(row[m],m)}`:`${f.properties.jud_name} · fără date`,{sticky:true});
      layer.on('click',()=>{if(row)showJudetInfo(row);else el('itext').textContent='Fără date';});
      layer.on('mouseover',function(){this.setStyle({weight:2,color:'#cc3300'});});
      layer.on('mouseout', function(){CLAYER.resetStyle(this);});
    }
  }).addTo(MAP);

}

function buildPointsLayer(m){
  const data=getGridData(),vals=data.map(r=>mVal(r,m)),mx=Math.max(...vals,0)||1,layers=[];
  data.forEach(r=>{
    const v=mVal(r,m);if(v==null)return;
    const t=Math.sqrt(v/mx);
    const c=L.circleMarker([r.LAT_BIN||r.LAT2,r.LON_BIN||r.LON2],
      {radius:Math.max(1,13*t),color:'transparent',fillColor:fireHex(t),fillOpacity:.84,weight:0});
    c.bindTooltip(`${MLABELS[m]} · ${fmtVal(v,m)}`,{sticky:true});
    c.on('click',()=>showCellInfo(r));layers.push(c);
  });
  PLAYER=L.layerGroup(layers).addTo(MAP);

}

function buildUatLayer(m){
  const selJ=document.getElementById('uat-jud').value;
  const uatData=getUatDataFiltered(selJ);
  const statsLk={};uatData.forEach(u=>statsLk[u.UAT_SIRUTA]=u);
  const vals=uatData.map(u=>mVal(u,m)),mx=Math.max(...vals,0)||1;
  let feats=UAT_GEO.features;
  if(selJ)feats=feats.filter(f=>f.properties.cc===selJ);

  const TS={'Municipiu resedinta de judet':'Municipiu (reșed.)','Municipiu, altul decat resedinta de judet':'Municipiu',
    'Oras':'Oraș','Comuna':'Comună','Sectoarele municipiului Bucuresti':'Sector București'};

  UALAYER=L.geoJSON({type:'FeatureCollection',features:feats},{
    style:f=>{
      const row=statsLk[f.properties.siruta],v=row?mVal(row,m):0,t=Math.sqrt(v/mx);
      return{color:'rgba(80,80,80,.4)',weight:.7,fillColor:row?fireHex(t):'#78838e',fillOpacity:.86};
    },
    onEachFeature:(f,layer)=>{
      const p=f.properties,row=statsLk[p.siruta],v=row?mVal(row,m):null;
      layer.bindTooltip(`<b>${p.name}</b> · ${p.cc}<br>${MLABELS[m]}: <b>${v!==null?fmtVal(v,m):'fără date'}</b>`,{sticky:true});
      layer.on('click',()=>{
        const popup=`<div class="ptitle">${p.name}</div>
          <div class="ptype">${TS[p.type]||p.type} · ${p.cn||p.cc}</div>
          <div class="prow"><span>SIRUTA</span><span class="pval">${p.siruta}</span></div>
          <div class="pdiv"></div>
          ${row?`
          <div class="prow"><span>Nr. detecții</span><span class="pval ${m==='count'?'pact':''}">${row.count.toLocaleString('ro-RO')}</span></div>
          <div class="prow"><span>FRP mediu</span><span class="pval ${m==='frp_mean'?'pact':''}">${fmtVal(row.frp_mean,'frp_mean')}</span></div>
          <div class="prow"><span>FRP maxim</span><span class="pval ${m==='frp_max'?'pact':''}">${fmtVal(row.frp_max,'frp_max')}</span></div>
          <div class="prow"><span>Sumă FRP</span><span class="pval ${m==='frp_sum'?'pact':''}">${fmtVal(row.frp_sum,'frp_sum')}</span></div>
          `:'<div style="color:var(--muted);font-size:.65rem">Fără date în arhivă</div>'}`;
        layer.bindPopup(popup).openPopup();
        if(row)showUATInfo(row,p,m);else el('itext').textContent='Fără date';
      });
      layer.on('mouseover',function(){this.setStyle({weight:2,color:'#cc3300'});});
      layer.on('mouseout', function(){UALAYER.resetStyle(this);});
    }
  }).addTo(MAP);


}
function onUatJudChange(){
  refreshMap();
  MAP.fitBounds(UALAYER?.getBounds().isValid()?UALAYER.getBounds():country,{padding:[10,10]});
}
function ranked(m){
  const rows=ALAYER==='uat'?getUatDataFiltered(el('uat-jud').value):getJudetData();
  return rows.filter(r=>r[m]!=null).sort((a,b)=>b[m]-a[m]);
}
function buildRank(){
  const m=getMetric(),rows=ranked(m);
  el('rank-title').textContent=(ALAYER==='uat'?'Top UAT':'Top județe')+' · '+MLABELS[m];
  if(!rows.length)el('rlist').textContent='Fără date';
  rows.slice(0,10).forEach((r,i)=>{
    const btn=document.createElement('button');
    btn.className='rrow';
    btn.innerHTML=`<span class="rnum">${i+1}</span><span class="rname">${r.UAT_NAME??r.JUDET_NAME}</span>
      <div class="rbw"><div class="rbar" style="width:${100*r[m]/(rows[0][m]||1)}%"></div></div>
      <span class="rval">${fmtVal(r[m],m)}</span>`;
    btn.onclick=()=>showDetail(r);
    el('rlist').append(btn);
  });
}
function showDetail(r){
  const m=getMetric(),rows=ranked(m);
  const i=(!r.UAT_SIRUTA&&!r.JUDET_CODE)?-1:rows.findIndex(x=>r.UAT_SIRUTA?x.UAT_SIRUTA===r.UAT_SIRUTA:x.JUDET_CODE===r.JUDET_CODE);
  el('itext').innerHTML=`<div class="big">${r.UAT_NAME??r.JUDET_NAME??'Celulă'}</div>`+
    (r.UAT_SIRUTA?`SIRUTA ${r.UAT_SIRUTA} · ${r.UAT_CC}<br>`:'')+
    (i>=0?`Rang #${i+1}/${rows.length} · ${MLABELS[m]}<br>`:'')+
    Object.keys(MLABELS).map(k=>MLABELS[k]+' · <b>'+num(r[k])+'</b>').join('<br>');
}
function showCellInfo(r){
  showDetail({...r,JUDET_NAME:(r.LAT_BIN??r.LAT2)+'°N · '+(r.LON_BIN??r.LON2)+'°E'});
}
const showJudetInfo=showDetail,showUATInfo=showDetail;
function onTimeModeChange(){
  TMODE=el('m-time').value;
  if(PLAYIV)togglePlay();
  refreshMap();
}
function onSlider(){refreshMap();}

function togglePlay(){
  const btn=document.getElementById('playbtn');
  if(PLAYIV){clearInterval(PLAYIV);PLAYIV=null;btn.textContent='▶ Play';return;}
  btn.textContent='⏹ Stop';
  const sl=document.getElementById('yslider'),sp=+document.getElementById('speedsel').value;
  PLAYIV=setInterval(()=>{let v=+sl.value+1;if(v>+sl.max)v=+sl.min;sl.value=v;onSlider(v);},sp);
}


// ── Header badges ─────────────────────────────────────────────────────────
function updateHeaderBadges() {
  // Totalul real = suma din by_year_src (sursă unică de adevăr)
  const total = D.by_year_src.reduce((s,r)=>s+['MODIS','SNPP','NOAA20','NOAA21'].reduce((ss,k)=>ss+(r[k]||0),0),0);
  document.getElementById('badge-total').textContent =
    total.toLocaleString('ro-RO') + ' înregistrări';

  el('badge-update').textContent='Actualizare '+D.kpis.last_update;
}

// ═══════════════════════════════════════════════════════
// INIT
// ═══════════════════════════════════════════════════════
const mtt=document.createElement('div');
mtt.id='mtt';
mtt.style.cssText='position:fixed;background:rgba(10,14,23,.95);border:1px solid rgba(76,201,240,.3);border-radius:8px;padding:6px 11px;font-size:.7rem;color:#f0f4ff;pointer-events:none;z-index:9999;display:none;line-height:1.5';
document.body.appendChild(mtt);

// ═══════════════════════════════════════════════════════
// TAB LIVE — DETECȚII RECENTE
// ═══════════════════════════════════════════════════════
let LIVE_MAP = null, LIVE_LAYER = null;
let LIVE_INITED = false;

// Data curentă în format YYYY-MM-DD
function todayStr() {
  return new Date().toISOString().slice(0,10);
}
function yesterdayStr() {
  const d = new Date(); d.setUTCDate(d.getUTCDate()-1);
  return d.toISOString().slice(0,10);
}
function nDaysAgoStr(n) {
  const d = new Date(); d.setUTCDate(d.getUTCDate()-n);
  return d.toISOString().slice(0,10);
}

function setLiveToday() {
  const t = todayStr();
  document.getElementById('live-date-from').value = t;
  document.getElementById('live-date-to').value   = t;
  loadLiveData();
}
function setLiveYesterday() {
  const y = yesterdayStr();
  document.getElementById('live-date-from').value = y;
  document.getElementById('live-date-to').value   = y;
  loadLiveData();
}

function initLiveMap() {
  if (LIVE_INITED) return;
  LIVE_MAP = L.map('live-map', {center:[45.9,25.0], zoom:7, attributionControl:false});
  baseMap(LIVE_MAP);
  LIVE_INITED = true;
  setTimeout(()=>LIVE_MAP.invalidateSize(), 100);

  // Setăm datele implicite și încărcăm azi
  const today = todayStr();
  document.getElementById('live-date-from').value = today;
  document.getElementById('live-date-to').value   = today;
  loadLiveData();
}

// Culoare punct după FRP (verde mic → roșu mare)
function frpColor(frp) {
  if (frp <= 2)  return '#06d6a0';
  if (frp <= 5)  return '#4cc9f0';
  if (frp <= 15) return '#ffd166';
  if (frp <= 50) return '#ff8c42';
  return '#ff4d1c';
}

function frpRadius(frp) {
  return Math.max(4, Math.min(18, 4 + Math.sqrt(frp) * 1.2));
}

function loadLiveData(){
  const a=el('live-date-from').value,b=el('live-date-to').value;
  const r=window.__RECENT__;
  el('live-detail-text').textContent='Selectează o detecție.';
  el('live-mode-badge').textContent='—';
  if(LIVE_LAYER){LIVE_MAP.removeLayer(LIVE_LAYER);LIVE_LAYER=null;}
  ['lk-count','lk-frp-max','lk-frp-mean','lk-updated','lk-period'].forEach(id=>el(id).textContent='—');
  el('live-list').replaceChildren();
  el('live-list-title').textContent='Detecții';
  const status=el('live-status');
  if(!a||!b||a>b||b>todayStr()||(Date.parse(b)-Date.parse(a))/86400000>=7){
    status.textContent='Selectează 1–7 zile UTC, fără date viitoare.';
    return;
  }
  const end=r?.generated.slice(0,10);
  if(!r||a<new Date(Date.parse(end)-(r.days_covered-1)*86400000).toISOString().slice(0,10)||b>end){
    el('live-mode-badge').textContent='Arhivă lunară';
    status.textContent='Puncte zilnice indisponibile. Sunt afișate totaluri naționale pentru luni întregi.';
    el('live-list-title').textContent='Luni din arhivă';
    for(const month of new Set([a.slice(0,7),b.slice(0,7)])){
      const row=D.heatmap.find(q=>q.YEAR===+month.slice(0,4)&&q.MONTH===+month.slice(5));
      const line=document.createElement('p');
      line.textContent=month+' · '+(row?num(row.count)+' det.':'fără date');
      el('live-list').append(line);
    }
    return;
  }
  const available=r.points.filter(p=>p.date>=a&&p.date<=b);
  const points=available.filter(p=>!p.unassigned);
  el('live-mode-badge').textContent='NRT · provizoriu';
  status.textContent=(points.length?points.length+' puncte':'Fără observații în fișier')+' · generat '+r.generated.slice(0,16).replace('T',' ')+' UTC';
  if(available.length>points.length)status.textContent+=' · '+(available.length-points.length)+' fără atribuire UAT, excluse';
  el('lk-updated').textContent=r.generated.slice(11,16);
  renderLivePoints(points,a,b);
}

function renderLivePoints(points, dateFrom, dateTo) {
  if (LIVE_LAYER) { LIVE_MAP.removeLayer(LIVE_LAYER); LIVE_LAYER=null; }
  if (!points.length) {
    document.getElementById('lk-count').textContent    = '0';
    document.getElementById('lk-frp-max').textContent  = '—';
    document.getElementById('lk-frp-mean').textContent = '—';
    document.getElementById('lk-period').textContent   = dateFrom===dateTo?dateFrom:`${dateFrom} → ${dateTo}`;
    renderLiveList([]);
    return;
  }

  const layers = [];
  points.forEach(p => {
    const c = L.circleMarker([p.lat, p.lon], {
      radius:      frpRadius(p.frp),
      color:       'transparent',
      fillColor:   frpColor(p.frp),
      fillOpacity: 0.85,
      weight:      0,
    });
    const timeStr = p.time ? p.time.slice(0,2)+':'+p.time.slice(2) : '—';
    c.bindTooltip(
      `<b>${p.date} ${timeStr} UTC</b><br>FRP: <b>${p.frp} MW</b><br>${p.src} / ${p.sat}`,
      {sticky: true}
    );
    c.on('click', () => showLiveDetail(p));
    layers.push(c);
  });

  LIVE_LAYER = L.featureGroup(layers).addTo(LIVE_MAP);

  // KPIs
  const frps = points.map(p => p.frp);
  const fmax = Math.max(...frps).toFixed(1);
  const fmean= (frps.reduce((s,v)=>s+v,0)/frps.length).toFixed(1);
  document.getElementById('lk-count').textContent    = points.length.toLocaleString('ro-RO');
  document.getElementById('lk-frp-max').textContent  = fmax;
  document.getElementById('lk-frp-mean').textContent = fmean;
  document.getElementById('lk-period').textContent   = dateFrom===dateTo?dateFrom:`${dateFrom} → ${dateTo}`;

  renderLiveList(points);

  // Zoom pe puncte
  if (layers.length > 0) {
    try { LIVE_MAP.fitBounds(LIVE_LAYER.getBounds(), {padding:[30,30],maxZoom:9}); } catch(e){}
  }
}

function renderLiveList(points) {
  const titleEl = document.getElementById('live-list-title');
  const listEl  = document.getElementById('live-list');
  titleEl.textContent = 'Top detecții după FRP';

  if (!points.length) {
    listEl.innerHTML = '<div style="font-size:.68rem;color:var(--muted);padding:.5rem 0">Fără observații atribuite în fișier.</div>';
    return;
  }

  const top = [...points].sort((a,b) => b.frp - a.frp).slice(0,15);
  listEl.innerHTML = top.map((p,i) => {
    const timeStr = p.time ? p.time.slice(0,2)+':'+p.time.slice(2) : '';
    return `<button class="live-row" data-i="${i}">
      <div class="live-row-dot" style="background:${frpColor(p.frp)}"></div>
      <div class="live-row-info">
        <div>${p.src} / ${p.sat} ${p.dn==='D'?'☀':'🌙'}</div>
        <div class="live-row-date">${p.date} ${timeStr} UTC</div>
      </div>
      <div class="live-row-frp">${p.frp} MW</div>
    </button>`;
  }).join('');
  listEl.querySelectorAll('button').forEach(b=>b.onclick=()=>showLiveDetail(top[b.dataset.i]));
}

// ── Detalii punct ─────────────────────────────────────────────────────────
function showLiveDetail(p) {
  const timeStr = p.time ? p.time.slice(0,2)+':'+p.time.slice(2)+' UTC' : '—';
  const dnLabel = p.dn === 'D' ? '☀ Zi' : '🌙 Noapte';
  document.getElementById('live-detail-text').innerHTML =
    `<div class="big">${p.frp} MW</div>` +
    `<div style="color:var(--muted);font-size:.62rem;margin-bottom:.5rem">Fire Radiative Power</div>` +
    `Data: <b>${p.date}</b><br>` +
    `Ora: <b>${timeStr}</b><br>` +
    `Județ: <b>${p.jud||'—'}</b><br>` +
    `Sursă: <b>${p.src}</b> · Satelit: <b>${p.sat}</b><br>` +
    `Moment: <b>${dnLabel}</b><br>` +
    `<div style="margin-top:.4rem;font-size:.63rem;color:var(--muted)">${p.lat.toFixed(4)}°N · ${p.lon.toFixed(4)}°E</div>`;

  // Centrăm harta pe punct
  if (LIVE_MAP) LIVE_MAP.setView([p.lat, p.lon], Math.max(LIVE_MAP.getZoom(), 9));
}
// ── Tooltip sistem ──
const TOOLTIPS={
 'FRP maxim':'Cea mai mare putere radiativă observată, în MW.',
 'FRP mediu':'Suma puterilor împărțită la numărul de detecții, când ambele sunt disponibile.',
 'heatmap':'Gri indică o lună fără rând în arhivă. Culorile arată numărul de detecții.',
 'detectii-nocturne':'Procentul de înregistrări cu marcajul N din totalul cu marcaj D sau N.',
 'total-detectii':'O anomalie termică poate avea și origine industrială. Un incendiu poate produce mai multe detecții.',
 'cel-mai-activ-an':'Primul an dintre cei cu număr maxim de detecții.',
 'luna-de-varf':'Luna calendaristică cu cel mai mare total în selecție.',
 'ev-anuala':'Schimbarea acoperirii satelitare afectează comparațiile între ani.',
 'zi-noapte':'Clasificarea D/N din produsul satelitar.',
 'dist-frp':'Distribuție istorică separată, fără actualizări NRT.',
 'dist-confidence':'Conversia MODIS la clasele VIIRS nu este documentată.',
 'top-frp':'Clasament global după puterea radiativă. Brightness este temperatura de strălucire.',
 'info-tooltip':'Consultă Despre date pentru metodologie și limite.',
 'FIRMS':'Fire Information for Resource Management System',
 'MODIS':'MODIS · Terra și Aqua · nominal 1 km',
 'VIIRS SNPP':'VIIRS · 375 m','NOAA-20':'VIIRS · 375 m','NOAA-21':'VIIRS · 375 m'
};
async function start(){
  const p=new URLSearchParams(location.search);
  const pick=(id,k)=>{
    const item=el(id);
    if([...item.options].some(o=>o.value===p.get(k)))item.value=p.get(k);
  };
  if(!JT||JT.national_stats.total_count!==D.kpis.total){
    el('scope').textContent='Fișiere de date nesincronizate. Reîncarcă pagina după actualizare.';
    document.querySelectorAll('.panel,.tabs').forEach(n=>n.style.display='none');
    return;
  }
  initSelects();
  el('years').textContent=first+'–'+last;
  el('scope').textContent='Arhivă de detecții termice, nu incendii confirmate. Include atribuiri istorice din afara limitelor UAT și posibile duplicate. Acoperire variabilă și ani parțiali. „—” indică date indisponibile.';
  el('yslider').min=first;el('yslider').max=last;
  if(years.includes(Number(p.get('y'))))el('yslider').value=p.get('y');
  for(const [id,k] of Object.entries({'f-yf':'yf','f-yt':'yt','f-src':'src','f-dn':'dn','j-sel1':'j1','j-sel2':'j2','m-time':'tmode','m-metric':'metric'}))pick(id,k);
  if(el('f-src').value!=='ALL')el('f-dn').value='ALL';
  for(const field of document.querySelectorAll('select,input')){
    field.setAttribute('aria-label',({'f-yf':'An început','f-yt':'An sfârșit','yslider':'An hartă','speedsel':'Viteză'})[field.id]||field.parentNode.querySelector('label')?.textContent||field.id);
  }
  const dialog=el('modal-despre');
  const close=dialog.querySelector('button');
  el('btn-despre').onclick=()=>{dialog.style.display='flex';close.focus();};
  close.onclick=()=>{dialog.style.display='none';el('btn-despre').focus();};
  document.addEventListener('keydown',e=>{
    if(dialog.style.display!=='flex')return;
    if(e.key==='Escape')close.click();
    if(e.key==='Tab'){e.preventDefault();close.focus();}
  });
  document.querySelectorAll('.card canvas').forEach(c=>{
    c.setAttribute('role','img');
    c.setAttribute('aria-label',c.closest('.card').querySelector('.ctitle').textContent);
  });
  updateHeaderBadges();buildFRPChart();buildConfChart();buildTable();
  applyFilters();
  if(p.has('j1')||p.has('j2'))onJudetChange();
  ALAYER=Object.hasOwn(layers,p.get('layer'))?p.get('layer'):'heat';
  TMODE=el('m-time').value;
  if(p.has('ujud')||p.has('uat')){
    if(await loadUATData()){
      pick('uat-jud','ujud');pick('j-uat','uat');onUATSelectChange();
    }
  }
  ready=true;
  const tab=['charts','map','live'].includes(p.get('tab'))?p.get('tab'):p.has('layer')?'map':'charts';
  switchTab(tab);

  window.addEventListener('resize',()=>{
    if(window.CURRENT_TAB==='charts')buildHeatmap();
    if(MAP&&window.CURRENT_TAB==='map'){
      MAP.invalidateSize();
      MAP.fitBounds(UALAYER?.getBounds().isValid()?UALAYER.getBounds():country,{animate:false});
    }
  });
}
start();

document.addEventListener('DOMContentLoaded', () => {
  const ttBox = document.getElementById('tt-box');
  document.addEventListener('mouseover', e => {
    const el = e.target.closest('[data-tt]');
    if (!el) return;
    const key = el.dataset.tt;
    if (!TOOLTIPS[key]) return;
    ttBox.innerHTML = TOOLTIPS[key];
    ttBox.classList.add('visible');
  });
  document.addEventListener('mousemove', e => {
    if (!ttBox.classList.contains('visible')) return;
    const x = e.clientX + 14;
    const y = e.clientY + 14;
    ttBox.style.left = (x + 280 > window.innerWidth ? e.clientX - 294 : x) + 'px';
    ttBox.style.top  = (y + 120 > window.innerHeight ? e.clientY - 130 : y) + 'px';
  });
  document.addEventListener('mouseout', e => {
    if (!e.target.closest('[data-tt]')) return;
    ttBox.classList.remove('visible');
  });
});
function buildMapTitle(){
  return [layers[ALAYER],MLABELS[getMetric()],ALAYER==='uat'&&el('uat-jud').value||'România',
    TMODE==='year'?year():first+'–'+last].join(' · ');
}
async function exportMap(){
  if(PLAYIV)togglePlay();
  const btn=document.querySelector('[onclick="exportMap()"]');
  const id=revision;
  btn.disabled=true;
  btn.textContent='Se generează…';
  try{
    await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
    const canvas=await html2canvas(el('map'),{scale:1,logging:false,ignoreElements:n=>n.classList.contains('leaflet-control-zoom')});
    if(id!==revision||window.CURRENT_TAB!=='map')throw Error('Selecție schimbată');
    const out=document.createElement('canvas');
    out.width=Math.max(canvas.width,740);out.height=canvas.height+162;
    const ctx=out.getContext('2d');
    ctx.fillStyle='#0d1421';ctx.fillRect(0,0,out.width,out.height);
    ctx.drawImage(canvas,(out.width-canvas.width)/2,66);
    ctx.fillStyle='#f6fbff';ctx.font='bold 20px sans-serif';ctx.fillText('România Fire Watch',20,27);
    ctx.font='15px sans-serif';ctx.fillStyle='#ffa36d';ctx.fillText(buildMapTitle(),20,51);
    const y=out.height-60;
    const g=ctx.createLinearGradient(20,0,out.width-20,0);
    gradient().forEach(([t,c])=>g.addColorStop(t,c));
    ctx.fillStyle=g;ctx.fillRect(20,y,out.width-40,9);
    ctx.font='13px sans-serif';ctx.fillStyle='#c7d7e6';
    ['left','center','right'].forEach((align,i)=>{
      ctx.textAlign=align;
      ctx.fillText(el(['leg-min','leg-mid','leg-max'][i]).textContent,[20,out.width/2,out.width-20][i],y-8);
    });
    ctx.textAlign='left';
    ctx.fillText(el('map-note').textContent,20,y+29,out.width-40);
    ctx.fillText('NASA FIRMS · limite geo-spatial.org · arhivă parțială · atribuiri incerte și posibile duplicate · '+D.kpis.last_update,20,y+49,out.width-40);
    const link=document.createElement('a');
    link.download='FireWatch_'+ALAYER+'_'+getMetric()+'.png';
    link.href=out.toDataURL();link.click();
    btn.textContent='↓ PNG hartă';
  }catch(e){btn.textContent='Reîncearcă exportul';}
  finally{btn.disabled=false;}
}

