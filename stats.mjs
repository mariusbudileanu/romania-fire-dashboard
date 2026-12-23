import {summary as summarize} from './analysis.mjs';

const months = ['Ian', 'Feb', 'Mar', 'Apr', 'Mai', 'Iun', 'Iul', 'Aug', 'Sep', 'Oct', 'Noi', 'Dec'];
const sources = {ALL:'Toate observațiile', MODIS:'MODIS', SNPP:'VIIRS Suomi NPP', NOAA20:'VIIRS NOAA-20', NOAA21:'VIIRS NOAA-21', D:'Zi', N:'Noapte'};
const products = ['MODIS','SNPP','NOAA20','NOAA21'];
const esc = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
const valid = Number.isFinite;
const total = values => values.reduce((a,b)=>a+b,0);
const period = (from,to)=> from===to ? String(from) : from+'–'+to;

export function deriveSeries(summary, from, to) {
  const values = summary.yearly.filter(r=>r.year>=from && r.year<=to);
  const known = values.filter(r=>valid(r.count));
  const peak = known.reduce((best,r)=>r.count>(best?.count||0)?r:best,null);
  const high = Math.max(...(summary.monthly || []));
  const month = high>0 ? summary.monthly.indexOf(high) : null;
  const mid = total(known.map(r=>r.year))/known.length;
  const den = total(known.map(r=>(r.year-mid)**2));
  const slope = den ? total(known.map(r=>(r.year-mid)*r.count))/den : null;
  let running = 0;
  const cumulative = values.map(({count})=> valid(count) ? running+=count : null);
  const rolling = values.map(({year},i)=>{
    const trio = values.slice(Math.max(0,i-2),i+1);
    return trio.length===3 && trio[0].year===year-2 && trio.every(r=>valid(r.count))
      ? total(trio.map(r=>r.count))/3 : null;
  });
  return {values,known,peak,month,slope,cumulative,rolling};
}

export function completeness(data, source) {
  const generated = data.kpis.last_update;
  const records = new Map(data.heatmap.map(r=>[r.YEAR+'-'+r.MONTH,r.count]));
  const signatures = new Map();
  for(const r of data.by_year_src) {
    const active = products.filter(k=>r[k]>0);
    const signature = products.includes(source) ? active.includes(source) ? source : null : active.join('/');
    const allMonths = months.every((m,i)=>records.has(r.YEAR+'-'+(i+1)));
    signatures.set(r.YEAR, allMonths && generated > r.YEAR+'-12-31' ? signature : null);
  }
  return {records,signatures};
}

// Only national counts with a stable set of contributing products qualify.
// A month row is necessary for comparison, never proof of complete coverage.
export function anomalies(values, reference, signatures) {
  if(!reference || reference.length<2) return null;
  const sensor = signatures.get(reference[0].year);
  if(!sensor || !reference.every(r=>valid(r.count) && signatures.get(r.year)===sensor))return null;
  const mean = total(reference.map(r=>r.count))/reference.length;
  const delta = values.map(r=>valid(r.count) && signatures.get(r.year)===sensor ? r.count-mean : null);
  return delta.some(valid) ? {mean,delta} : null;
}

function table(headers,rows,fmt,caption,sorting) {
  const cell = v=>valid(v)?fmt(v):v==null?'—':esc(v);
  return '<table><caption>'+esc(caption)+'</caption><thead><tr>'+
    headers.map((h,i)=>'<th scope="col"'+(sorting?.index===i?' aria-sort="'+sorting.dir+'"':'')+
      '><button type="button" data-sort="'+i+'" title="Sortează după '+esc(h)+'">'+esc(h)+'</button></th>').join('')+'</tr></thead><tbody>'+
    rows.map(row=>'<tr><th scope="row">'+esc(row[0])+'</th>'+
      row.slice(1).map(v=>'<td>'+cell(v)+'</td>').join('')+'</tr>').join('')+'</tbody></table>';
}

export function renderStats(container,ctx) {
  const {state:s,data,season,summary:base,territories,fmt,icon}=ctx;
  const b=s.compare ? ctx.summaryB : null;
  const source=s.source||'ALL';
  const national=!s.ids.length;
  const group=s.layer==='uat'?'uat':'choro';
  const series=deriveSeries(base,s.from,s.to);
  const other=b?deriveSeries(b,s.bfrom,s.bto):null;
  const {records,signatures}=completeness(data,source);
  const deviation=national && source==='ALL' ? anomalies(series.values,other?.values,signatures) : null;
  const interval=period(s.from,s.to), reference=b?period(s.bfrom,s.bto):'';
  const title=national?'România':territories.length<=3 ? territories.map(t=>t.name).join(' · ') :
    territories.length+(group==='uat'?' UAT-uri':' județe');
  const scope=title+' · '+interval+(b?' / '+reference:'')+' · '+sources[source];
  const allYears=Array.from(new Set([...series.values,...(other?.values||[])].map(r=>r.year))).sort();
  const fullYearGaps=allYears.filter(y=>!signatures.get(y));
  const isCombined=national && source==='ALL';
  const comparable=!!other && isCombined && series.values.length===other.values.length &&
    !fullYearGaps.length && new Set(allYears.map(y=>signatures.get(y))).size===1;
  const comparisonNote=comparable
    ? 'A și B au aceeași durată și aceleași produse active, cu rânduri în fiecare lună. Acoperirea completă nu este garantată. Diferența A − B pentru ponderea nocturnă se exprimă în puncte procentuale.'
    : 'Comparație directă nevalidată. Diferențele necesită intervale naționale de aceeași durată, fără filtru, cu aceleași produse active și toate lunile reprezentate.';
  const charts=new Map(), reports=new Map();
  const colors=['#ed602f','#3986ce','#119e89','#c98918','#9565c8','#cf4e8d'];
  const kpi=(title,v,sub)=>'<div class="st-kpi"><span>'+title+'</span><strong>'+esc(v)+'</strong><span>'+esc(sub)+'</span></div>';
  const option=(id,label,disabled=false)=>'<option value="'+id+'"'+(id===source?' selected':'')+(disabled?' disabled':'')+'>'+label+'</option>';
  const download=icon('download');
  const buttons=(id,png=true)=>'<div class="st-tools"><button type="button" class="btn" data-csv="'+id+'">'+download+' CSV</button>'+
    (png?'<button type="button" class="btn" data-png="'+id+'">'+download+' PNG</button>':'')+'</div>';
  const card=(id,title,sub,full=false,controls='')=>`
    <section class="st-card ${full?'st-wide':''}">
      <header><div><h3>${esc(title)}</h3><p class="st-sub" id="st-note-${id}">${esc(sub)}</p></div>
        <div class="st-controls">${controls}${buttons(id)}</div></header>
      <div class="st-plot"><canvas id="stat-${id}" role="img" aria-label="${esc(title)}"></canvas></div>
      <details class="st-data"><summary>Vezi tabelul</summary><div id="st-data-${id}" class="st-scroll"></div></details>
    </section>`;
  const tabCard=(id,title,sub)=>`<section class="st-card st-wide"><header><div><h3>${title}</h3>
    <p class="st-sub">${sub}</p></div>${buttons(id,false)}</header>
    <div class="st-scroll" id="stat-${id}"></div></section>`;
  const sourceSelect=`<label class="st-source">Filtru național
    <select id="stats-source">${Object.entries(sources).map(([k,v])=>option(k,v)).join('')}</select></label>`;
  const modes=`<select id="stat-mode" aria-label="Transformarea seriei anuale">
    ${option('annual','Anual')}${option('cumulative','Cumulat')}${option('rolling','Medie mobilă · 3 ani',!series.rolling.some(valid)&&!other?.rolling.some(valid))}
    ${option('anomaly','Abatere față de B',!deviation)}
  </select>`;
  const m=series.month;
  const latest=series.peak;
  const peakTitle=m==null?'—':months[m];
  const gapMsg=fullYearGaps.length?' * An parțial sau cu goluri în seria națională.':'';
  const sourceMsg=national?'':' Un filtru național anulează selecția teritorială.';
  const singleUnit=group==='uat'?'UAT':'județ';
  const locations=s.ids.length>1;
  const matrixAvailable=isCombined;
  const showMonths=!!(base.monthly || b?.monthly);
  const mainTitle=esc(title)+' <span>'+interval+(b?' / '+reference:'')+'</span>';
  const subtext=source!=='ALL'?sources[source]:'Înregistrări termice';
  const trendMsg=series.slope==null?'Minimum doi ani cu date':series.known.length+' ani cu date · det./an';
  const fixedFRP=total(data.frp_hist.map(r=>r.count));
  const fixedConfidence=total(data.conf_dist.map(r=>r.count));
  const fixedSeason=total(season.nat_doy.map(r=>r.count));
  const root=document.createElement('div');
  root.className='st-page';
  root.innerHTML=`
    <div class="st-top"><div><p class="st-tag">Analiză temporală</p><h2>${mainTitle}</h2></div>${sourceSelect}</div>
    <div class="st-kpis">
      <div id="stat-count">${kpi(subtext,fmt(base.count),b?'B · '+fmt(b.count)+' înregistrări':'Total în interval')}</div>
      ${kpi('An cu maxim',latest?.year??'—',latest?fmt(latest.count)+' înregistrări':'Fără valori pozitive')}
      ${base.monthly?kpi('Lună cu maxim',peakTitle,m==null?'Date indisponibile':fmt(base.monthly[m])+' înregistrări'):
        kpi('Ani cu date',series.known.length,'din '+series.values.length+' ani selectați')}
      ${kpi('Pantă descriptivă',series.slope==null?'—':(series.slope>0?'+':'')+fmt(series.slope),trendMsg)}
    </div>
    <div class="st-note">${icon('info')}<div>${b?'Indicatorii de mai sus descriu A. ':''}O sursă termică poate fi detectată de mai multe ori. Numărul senzorilor variază.${gapMsg}${sourceMsg}
      <details><summary>Acoperire și metodă</summary>
        <p>Pot exista erori de atribuire teritorială. Panta regresiei liniare prin metoda celor mai mici pătrate descrie variația anuală a numărului de detecții. Include toți anii cu date, inclusiv anii parțiali, și nu măsoară riscul de incendiu.</p>
        ${fullYearGaps.length?'<p>* Ani parțiali, cu luni fără date sau cu produsul selectat indisponibil la nivel național ('+fullYearGaps.join(', ')+').</p>':''}
        <p>Abaterea necesită un interval B național de cel puțin doi ani. Sunt eligibili numai anii cu 12 luni reprezentate și aceleași produse active, fără filtru. Prezența tuturor lunilor nu garantează acoperirea completă.</p>
      </details></div></div>
    <div class="st-grid">
      ${card('annual','Evoluție anuală','',true,modes)}
      ${b?tabCard('comparison','Perioade în paralel',comparisonNote) : ''}
      ${locations?tabCard('territories','Comparație pe teritorii','Selecție de pe hartă · '+interval+(b?' și '+reference:'')+' · densități aproximative pe 100 km²') : ''}
      ${locations&&s.ids.length<=6?card('lines','Evoluție pe '+(group==='uat'?'UAT':'județe'),interval+' · seriile păstrează golurile în anii fără rânduri',true):''}
      ${showMonths?card('monthly','Distribuție lunară','Totaluri pe lună calendaristică.'+(b&&(!base.monthly||!b.monthly)?' Date disponibile doar pentru '+(base.monthly?'A':'B')+'.':''),!isCombined):''}
      ${isCombined?card('daynight','Zi și noapte',base.night==null?'Fără date':fmt(base.night,1)+'% dintre înregistrările din A sunt nocturne. Marcaj D/N din produs.'):''}
      ${isCombined?card('product','Acoperire pe produse','Debutul fiecărei serii corespunde primei valori pozitive din arhivă. Valorile sunt numere de înregistrări.',true):''}
      ${isCombined?card('power','Putere radiativă','FRP în MW · media și maximul anual acolo unde au fost publicate.',true):''}
      ${matrixAvailable?card('chronology','Evoluție lunară','Interval A · fiecare punct reprezintă o singură lună. Lipsa unui rând întrerupe linia.',true):''}
      ${matrixAvailable?tabCard('matrix','Lună × an','Interval A · culoarea se intensifică proporțional cu rădăcina pătrată a numărului de detecții. „—” indică o lună fără rând. Apasă anul pentru a-l selecta pe hartă.'):''}
    </div>
    ${!matrixAvailable?'<p class="st-note">'+icon('info')+'<span>Matricea lună × an și distribuțiile pe produse și zi/noapte sunt disponibile numai la nivel național, fără filtru de sursă. '+(!showMonths?'Distribuția lunară există doar pentru întreaga arhivă la nivel de județ și pentru intervale naționale fără filtru.':'')+'</span></p>':''}
    <details id="stat-archive" class="st-archive"><summary>Serii de referință și maxime istorice <span>Independent de filtrele curente</span></summary>
      <div class="st-grid">
        ${card('season','Sezonalitate istorică',fmt(fixedSeason)+' înregistrări naționale · 36 de intervale pe an, câte trei pe lună (1–10, 11–20 și 21–sfârșitul lunii).',true,
           '<label>Arie <select id="stat-season-county"><option value="">România</option>'+data.by_judet.slice().sort((a,b)=>a.JUDET_NAME.localeCompare(b.JUDET_NAME,'ro')).map(r=>'<option value="'+esc(r.JUDET_CODE)+'">'+esc(r.JUDET_NAME)+'</option>').join('')+'</select></label>')}
        ${card('hist','Distribuție FRP',fmt(fixedFRP)+' înregistrări istorice · clase de putere în MW, cu lățimi diferite.')}
        ${card('confidence','Încrederea detecției',fmt(fixedConfidence)+' înregistrări istorice · clasele VIIRS și intervalele MODIS sunt prezentate separat.')}
        ${tabCard('extremes','Primele 20 după FRP','Întreaga arhivă · FRP este puterea radiativă a unei detecții, nu suprafața arsă.')}
      </div>
    </details>`;
  container.replaceChildren(root);
  const get=id=>root.querySelector('#'+id);
  const computed=getComputedStyle(root);
  const css=name=>computed.getPropertyValue('--'+name).trim();
  const report=(id,title,headers,rows,draw=true)=>{
    reports.set(id,{title,headers,rows});
    const node=get('st-data-'+id)||get('stat-'+id);
    if(draw){
      node.dataset.report=id;
      node.innerHTML=table(headers,rows,fmt,title);
    }
    for(const action of ['csv','png']){
      const button=root.querySelector('[data-'+action+'="'+id+'"]');
      if(button)button.setAttribute('aria-label','Descarcă '+action.toUpperCase()+' · '+title);
    }
  };
  const bind=(id,title,labels,sets,{type='bar',stacked=false,highlight=false,select=false,fixed=false,zero=true,diverging=false}={})=>{
    const canvas=get('stat-'+id);
    charts.get(id)?.destroy();
    const datasets=sets.map(([label,values],i)=>{
      const fill=colors[i%colors.length];
      const shade=diverging?values.map(v=>v>=0?colors[0]:colors[1]):highlight&&i===0?values.map(v=>v===Math.max(...values)?fill:'#f4996d'):fill;
      return {label,data:values,backgroundColor:shade,borderColor:fill,borderRadius:type==='bar'?3:0,
              borderWidth:type==='bar'?0:2,pointRadius:values.length>80?1:2,pointHoverRadius:4,spanGaps:false,maxBarThickness:52};
    });
    const text=css('muted'),grid=css('line');
    const annualAxis=['annual','lines','daynight','product','power'].includes(id);
    const labelAt=i=>String(labels[i])+(annualAxis&&fullYearGaps.includes(labels[i])?'*':'');
    const chart=new window.Chart(canvas,{type,data:{labels,datasets},options:{
      responsive:true,maintainAspectRatio:false,animation:false,locale:'ro-RO',
      interaction:{mode:'index',intersect:false},
      onClick:select?(_,items)=>{if(items.length){const year=Number(labels[items[0].index]);ctx.selectPeriod(year,year);}}:undefined,
      plugins:{legend:{display:sets.length>1,position:'bottom',labels:{color:text,boxHeight:9,boxWidth:9,padding:14}},
        tooltip:{callbacks:{title:items=>items.length?labelAt(items[0].dataIndex):"",label:c=>c.dataset.label+' · '+fmt(c.parsed.y)}}},
      scales:{x:{stacked,grid:{display:false},ticks:{color:text,maxRotation:0,autoSkip:true,callback:labelAt,maxTicksLimit:labels.length>24?14:undefined}},
        y:{stacked,beginAtZero:zero,grid:{color:grid},border:{display:false},ticks:{color:text,maxTicksLimit:6,callback:v=>fmt(v)}}}
    }});
    charts.set(id,chart);
    const fullTitle=title+' · '+(fixed?'Arhivă istorică':scope)+(annualAxis?gapMsg:'');
    canvas.setAttribute('aria-label',fullTitle);
    report(id,fullTitle,['Categorie',...sets.map(([name])=>name)],labels.map((v,i)=>[String(v),...sets.map(([,values])=>values[i])]));
  };
  const labels=series.values.map(r=>r.year);
  const comparisonYears=other?.values.map(r=>r.year);
  const modesSelect=get('stat-mode');
  const renderAnnual=()=>{
    const mode=modesSelect.value;
    const years=b&&mode!=='anomaly'?[...new Set([...labels,...comparisonYears])].sort((a,b)=>a-b):labels;
    const dataset=(serie)=>{
      const counts=mode==='anomaly'?deviation.delta:mode==='annual'?serie.values.map(r=>r.count):serie[mode];
      const byYear=new Map(serie.values.map((r,i)=>[r.year,counts[i]]));
      return years.map(y=>byYear.get(y)??null);
    };
    const metric={annual:'Detecții',cumulative:'Detecții cumulate',rolling:'Medie mobilă la 3 ani',
      anomaly:'Abatere în detecții față de media '+reference}[mode];
    const sets=[[b?'A · '+interval+' · '+metric:metric,dataset(series)]];
    if(b&&mode!=='anomaly')sets.push(['B · '+reference+' · '+metric,dataset(other)]);
    const help={
      annual:'Selectează un an din grafic pentru a restrânge perioada. „—” în tabel înseamnă fără date.',
      cumulative:'Sumă de la începutul fiecărui interval, pe rândurile disponibile. Golurile rămân vizibile.',
      rolling:'Media anului curent și a celor doi anteriori din interval. Trei rânduri consecutive obligatorii. Anii parțiali pot influența media.',
      anomaly:deviation?'Diferență în detecții față de media B ('+fmt(deviation.mean)+' pe an). Doar ani cu 12 luni reprezentate și aceleași produse active.':''
    };
    get('st-note-annual').textContent=help[mode]+(b&&!deviation?' Abatere indisponibilă. Vezi „Acoperire și metodă”.':'');
    bind('annual','Evoluție · '+modesSelect.selectedOptions[0].textContent,years,sets,{
      type:['annual','anomaly'].includes(mode)?'bar':'line',highlight:!b,select:true,diverging:mode==='anomaly'});
  };
  renderAnnual();
  modesSelect.onchange=renderAnnual;
  get('stats-source').onchange=e=>ctx.setSource(e.target.value);

  if(b){
    const compared=(name,a,b)=>{
      const diff=comparable&&valid(a)&&valid(b)?a-b:null;
      return [name,a,b,diff,valid(diff)&&b>0?100*diff/b:null];
    };
    report('comparison','A și B · '+scope,['Indicator','A · '+interval,'B · '+reference,'A − B','(A − B) / B (%)'],[
      compared('Detecții',base.count,b.count),compared('Maxim anual',latest?.count,other.peak?.count),
      compared('FRP mediu (MW)',base.frp_mean,b.frp_mean),compared('FRP maxim (MW)',base.frp_max,b.frp_max),
      compared('Noapte (%)',base.night,b.night),compared('Ani cu date',series.known.length,other.known.length)]);
  }
  if(locations){
    const units=territories.map(t=>({...t,
      a:summarize(group,[t.id],s.from,s.to),b:b?summarize(group,[t.id],s.bfrom,s.bto):null}));
    report('territories','Comparație · '+scope,[singleUnit,'Cod','Detecții A',...(b?['Detecții B']:[]),'FRP mediu A (MW)','FRP maxim A (MW)','Densitate A','Suprafață (km²)'],
      units.map(t=>[t.name,t.id,t.a.count,...(b?[t.b.count]:[]),t.a.frp_mean,t.a.frp_max,t.a.density,t.a.area]));
    if(units.length<=6)bind('lines','Detecții pe teritorii · A',labels,units.map(t=>[t.name+' · '+t.id,deriveSeries(t.a,s.from,s.to).values.map(r=>r.count)]),{type:'line'});
  }
  if(showMonths)bind('monthly','Luni',months,[
    ...(base.monthly?[[b?'A · '+interval:'Detecții',base.monthly]]:[]),
    ...(b?.monthly?[['B · '+reference,b.monthly]]:[])],{highlight:!b});
  if(isCombined){
    const yearMap=(rows,yKey='YEAR')=>new Map(rows.map(r=>[r[yKey],r]));
    const night=yearMap(data.daynight), sensors=yearMap(data.by_year_src), power=yearMap(data.frp_year,'year');
    bind('daynight','Detecții zi și noapte · A',labels,[['Zi',labels.map(y=>night.get(y)?.D)],['Noapte',labels.map(y=>night.get(y)?.N)]],{stacked:true});
    bind('product','Detecții pe produs · A',labels,products.map(k=>{
      const first=Math.min(...data.by_year_src.filter(r=>r[k]>0).map(r=>r.YEAR));
      return [sources[k],labels.map(y=>y<first?null:sensors.get(y)?.[k])];
    }),{stacked:true});
    bind('power','FRP · A',labels,[['Maxim (MW)',labels.map(y=>power.get(y)?.frp_max??null)],
      ['Medie (MW)',labels.map(y=>power.get(y)?.frp_mean??null)]],{type:'line'});
    const values=labels.map(y=>[y,...months.map((_,i)=>records.get(y+'-'+(i+1))??null)]);
    bind('chronology','Evoluție lunară · A',labels.flatMap(y=>months.map(m=>m+' '+y)),
      [['Detecții',values.flatMap(r=>r.slice(1))]],{type:'line'});
    const max=Math.max(...values.flatMap(r=>r.slice(1)),1);
    report('matrix','Detecții pe lună · A · '+interval,['An',...months],values,false);
    get('stat-matrix').innerHTML='<table><caption>Număr de detecții pe an și lună</caption><thead><tr><th scope="col">An</th>'+
      months.map(m=>'<th scope="col">'+m+'</th>').join('')+'</tr></thead><tbody>'+
      values.map(([year,...values])=>'<tr><th scope="row"><button type="button" class="btn" data-year="'+year+'" aria-label="Selectează anul '+year+'">'+year+'</button></th>'+
        values.map(v=>v==null?'<td class="st-gap">—</td>':'<td style="--pct:'+Math.round(85*Math.sqrt(v/max))+'%">'+fmt(v)+'</td>').join('')+'</tr>').join('')+'</tbody></table>';
  }
  const statArchive=get('stat-archive');
  const seasonArea=get('stat-season-county');
  const seasonChart=()=>{
    const code=seasonArea.value;
    const raw=code?season.by_jud_doy.filter(r=>r.JUDET_CODE===code):season.nat_doy;
    const lookup=new Map(raw.map(r=>[r.DECADE,r.count]));
    const units=Array.from({length:36},(_,i)=>i+1);
    const name=seasonArea.selectedOptions[0].textContent;
    get('st-note-season').textContent=fmt(total(raw.map(r=>r.count)))+' înregistrări · 36 de intervale pe an, câte trei pe lună (1–10, 11–20 și 21–sfârșitul lunii).';
    bind('season','Sezonalitate · '+name,units,[[name,units.map(i=>lookup.get(i-1)??null)]],{fixed:true,highlight:true});
  };
  seasonArea.onchange=seasonChart;
  statArchive.ontoggle=()=>{
    if(!statArchive.open||charts.has('season')||!root.isConnected)return;
    seasonChart();
    bind('hist','Distribuție FRP (MW)',data.frp_hist.map(r=>r.bin),[['Frecvență',data.frp_hist.map(r=>r.count)]],{fixed:true,highlight:true});
    bind('confidence','Încredere',data.conf_dist.map(r=>({l:'VIIRS scăzută',n:'VIIRS nominală',h:'VIIRS ridicată'})[r.conf]||r.conf),
      [['Frecvență',data.conf_dist.map(r=>r.count)]],{fixed:true,highlight:true});
    report('extremes','Top FRP · întreaga arhivă',['Rang','Data','FRP (MW)','Județ','Latitudine','Longitudine','Produs','Satelit','Temperatură de strălucire (K)','Moment'],
      data.top_frp.map((r,i)=>[i+1,r.ACQ_DATE,r.FRP,r.JUDET_NAME,String(r.LATITUDE),String(r.LONGITUDE),r.SOURCE,r.SATELLITE,r.BRIGHTNESS,r.DAYNIGHT]));
  };
  root.onclick=e=>{
    const el=e.target.closest('button');
    if(!el)return;
    const {csv,png,year,sort}=el.dataset;
    if(year)ctx.selectPeriod(+year,+year);
    if(sort!==undefined){
      const node=el.closest('[data-report]');
      const t=reports.get(node.dataset.report);
      const index=Number(sort),dir=el.parentElement.getAttribute('aria-sort')==='ascending'?'descending':'ascending';
      const collator=new Intl.Collator('ro',{numeric:true});
      t.rows.sort((a,b)=>{
        const x=a[index],y=b[index];
        if(x==null||y==null)return Number(x==null)-Number(y==null);
        const cmp=valid(x)&&valid(y)?x-y:collator.compare(x,y);
        return dir==='ascending'?cmp:-cmp;
      });
      node.innerHTML=table(t.headers,t.rows,fmt,t.title,{index,dir});
      node.querySelector('[data-sort="'+index+'"]').focus({preventScroll:true});
      return;
    }
    const report=reports.get(csv||png);
    if(!report)return;
    if(csv){
      const area=s.ids.length>10?s.ids.length+'-'+group:s.ids.length?s.ids.join('-'):'RO';
      const suffix=statArchive.contains(el)?'arhiva'+(csv==='season'?'-'+(seasonArea.value||'RO'):'')
        :[csv==='annual'?modesSelect.value:null,area,source,interval,reference].filter(Boolean).join('-');
      const legacy=statArchive.contains(el);
      const note=csv==='confidence'?'Clase VIIRS și scoruri MODIS separate':csv==='season'?'Trei intervale pe lună începând în zilele 1, 11 și 21':'';
      ctx.csv('analiza-'+csv+'-'+suffix,[...report.headers,'Serie','Precizări','Actualizare atlas UTC'],
        report.rows.map(row=>[...row,legacy?'Întreaga arhivă':scope,note,data.kpis.last_update]));
    }
    if(png)ctx.saveChart(get('stat-'+png),report.title);
  };
  return ()=>{charts.forEach(chart=>chart.destroy());root.remove();};
}
