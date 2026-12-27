import {accepts,analyze} from './research.mjs';
import {csv} from './exports.mjs';
import {cellId,corners,ordinal,iso,summarize} from './persistence.mjs';
const $=id=>document.getElementById(id);
const fmt=n=>n.toLocaleString('ro-RO');
const date=t=>iso(t).split('-').reverse().join('.');
const months='Ianuarie Februarie Martie Aprilie Mai Iunie Iulie August Septembrie Octombrie Noiembrie Decembrie'.split(' ');
const colors=['#ffe2b7','#ffb46f','#f77938','#d33e1d','#971d28','#500e29'];
const title={days:'Zile cu detecții',years:'Ani cu detecții',count:'Detecții',streak:'Serie maximă'};
const selected=id=>$(id).selectedOptions[0].text;
const display=id=>$(id).value;
const options=(id,a)=>a.forEach(v=>$(id).add(new Option(String(v),String(v))));
const label=(v,forms)=>v===1?forms[0]:forms[1];
const scale=(v,cuts)=>cuts.filter(x=>v>=x).length;
function key(id,cuts){
  $(id).innerHTML=[1,...cuts].map((v,i)=>'<span><i style="background:'+colors[i]+'"></i>'+
    (i===cuts.length?'≥ '+v:cuts[i]===v+1?v:v+'–'+(cuts[i]-1))+'</span>').join('');
}
$('theme').onclick=()=>{
  const t=document.documentElement.dataset.theme==='dark'?'light':'dark';
  document.documentElement.dataset.theme=t;
  try{localStorage.setItem('atlas-theme',t)}catch{}
};
async function start(){
  const response=await fetch('daily.json');
  if(!response.ok)throw Error('HTTP '+response.status);
  const a=await response.json();
  if(!a.platforms||a.rows.reduce((s,r)=>s+r[3],0)!==a.total)throw Error('Date incomplete');
  $('tool').hidden=false;
  $('status').textContent='Actualizat la '+date(ordinal(a.utc.slice(0,10)))+' · '+a.utc.slice(11,16)+' UTC';
  const endYear=+a.local.slice(0,4);
  const years=Array.from({length:endYear-1999},(_,i)=>2000+i);
  for(const id of ['first','last','year'])options(id,years);
  const counties=JGJ.features.map(f=>f.properties).sort((a,b)=>a.jud_name.localeCompare(b.jud_name,'ro'));
  for(const c of counties)$('county').add(new Option(c.jud_name,c.code));
  for(const [i,p] of a.products.entries())$('product').add(new Option(['MODIS','VIIRS Suomi NPP','VIIRS NOAA-20','VIIRS NOAA-21'][i],p));
  const controls=['first','last','county','product','zone','year','metric','source','light'];
  const query=new URLSearchParams(location.search);
  $('year').value=$('last').value=endYear;
  for(const id of controls)if([...$(id).options].some(o=>o.value===query.get(id)))$(id).value=query.get(id);
  function selectYear(){
    $('first').value=$('last').value=display('year');
  }
  if(query.get('year')===display('year')&&!query.has('first')&&!query.has('last'))selectYear();
  if(+display('first')>+display('last'))$('first').value=display('last');
  let rows=a.rows;
  function subset(){
    rows=a.rows.filter(r=>accepts(r[4],display('source'),display('light')));
  }
  subset();
  let day=null,cell=null,summary,filtered,rank=[],page=0,polygons=new Map();
  const map=L.map('gridmap',{preferCanvas:true,zoomSnap:.25,minZoom:5,maxZoom:13,scrollWheelZoom:false,attributionControl:false});
  L.control.attribution({prefix:false}).addTo(map).addAttribution('NASA FIRMS · geo-spatial.org · Leaflet');
  const outline=L.geoJSON(JGJ,{interactive:false,style:{weight:.9,color:'#819199',fillOpacity:1,fillColor:'#faf9f2'}}).addTo(map);
  const limits=()=>outline.getLayers().find(l=>l.feature.properties.code===display('county'))?.getBounds()||outline.getBounds();
  const fit=()=>map.fitBounds(limits(),{padding:[10,10],maxZoom:9});
  fit();
  const group=L.layerGroup().addTo(map);
  const selectedLayer=L.layerGroup().addTo(map);
  const reset=L.control({position:'topright'});
  reset.onAdd=()=>{
    const b=L.DomUtil.create('button','btn');b.textContent='Încadrează';
    L.DomEvent.disableClickPropagation(b);b.onclick=fit;return b;
  };
  reset.addTo(map);
  new ResizeObserver(()=>map.invalidateSize()).observe($('gridmap'));
  function updateUrl(){
    const q=new URLSearchParams();
    for(const id of controls)if(display(id))q.set(id,display(id));
    if(day!==null)q.set('day',iso(day));
    if(cell!==null)q.set('cell',cell);
    history.replaceState(null,'','?'+q);
  }
  function params(){
    const local=display('zone')!=='UTC';
    return {first:Math.max(ordinal('2000-11-01'),ordinal(display('first')+'-01-01')),
      last:Math.min(ordinal((local?a.local:a.utc).slice(0,10)),ordinal(display('last')+'-12-31')),
      local,county:a.counties.indexOf(display('county')),product:a.products.indexOf(display('product')),cell,day};
  }
  function calendar(){
    const y=+display('year'),cuts=[2,5,10,25,100];
    let html='',count=0,n=0;
    for(let i=0;i<12;i++){
      const lo=ordinal(y+'-'+String(i+1).padStart(2,'0')+'-01');
      const skip=(new Date(Date.UTC(y,i,1)).getUTCDay()+6)%7;
      const length=new Date(Date.UTC(y,i+1,0)).getUTCDate();
      html+='<div class="month"><b>'+months[i]+'</b>'+['L','Ma','Mi','J','V','S','D'].map(w=>'<span>'+w+'</span>').join('')+'<i></i>'.repeat(skip);
      for(let j=0;j<length;j++){
        const t=lo+j,v=summary.calendar.get(t),na=t<filtered.first||t>filtered.last;
        const k=scale(v,cuts),text=date(t)+' · '+(na?'în afara intervalului':v?fmt(v)+' detecții':'fără înregistrări');
        if(v){count+=v;n++}
        const style=v?'background:'+colors[k]+';color:'+(k<3?'#3a1c12':'white'):'';
        html+='<button data-time="'+t+'" title="'+text+'" aria-label="'+text+'" aria-pressed="'+(day===t)+'" style="'+style+'" '+(na?'disabled':'')+'>'+(j+1)+'</button>';
      }
      html+='</div>';
    }
    $('months').innerHTML=html;
    $('scope').textContent=(cell?cellId(cell):selected('county'))+' · '+fmt(count)+' detecții în '+n+' zile · '+selected('zone');
    key('daykey',cuts);
    $('daykey').innerHTML+='<span><i style="background:var(--bg)"></i>Fără înregistrări</span>';
    $('clearDay').hidden=day===null;
    const value=summary.calendar.get(day);
    $('daynote').textContent=day===null?'Alege o zi pentru a vedea distribuția detecțiilor pe hartă.':date(day)+' · '+(value?fmt(value)+' detecții':'Fără înregistrări')+' · '+(cell?cellId(cell):selected('county'));
  }
  function table(){
    const size=10,pages=Math.ceil(rank.length/size);
    $('rank').innerHTML=rank.slice(page*size,(page+1)*size).map(r=>'<tr class="'+(cell===r.id?'active':'')+'"><td><button data-cell="'+r.id+'">'+cellId(r.id)+'</button></td>'+
      [fmt(r.count),fmt(r.days),r.years,r.streak,date(r.first),date(r.last)].map(x=>'<td>'+x+'</td>').join('')+'</tr>').join('');
    $('prev').disabled=!page;$('next').disabled=page+1>=pages;
    $('page').textContent=pages?'Pagina '+(page+1)+' din '+pages:'Fără înregistrări în selecție';
  }
  function highlight(){
    selectedLayer.clearLayers();
    if(cell)L.polygon(corners(a.nodes,cell),{fill:false,color:'#006eb9',weight:3,interactive:false}).addTo(selectedLayer);
    $('clearCell').hidden=!cell;
    const r=summary.grid.get(cell);
    $('details').textContent=r?cellId(cell)+' · '+fmt(r.count)+' detecții · '+fmt(r.days)+' zile · '+r.years+' ani · serie maximă de '+r.streak+' '+label(r.streak,['zi','zile'])+' ('+date(r.start)+' – '+date(r.end)+')':
      cell?cellId(cell)+' · fără înregistrări în perioada selectată':rank.length?'Alege o celulă pe hartă sau în tabel pentru a vedea calendarul ei.':'Fără înregistrări pentru selecția curentă.';
    table();
  }
  function choose(id,zoom=false){
    cell=id===cell?null:id;
    filtered=params();summary=summarize(rows,filtered);
    if(zoom&&cell)map.fitBounds(polygons.get(cell).getBounds(),{maxZoom:9});
    highlight();calendar();updateUrl();
  }
  function render(recenter=false){
    const limit=+(display('zone')==='UTC'?a.utc:a.local).slice(0,4);
    for(const id of ['first','last','year']){
      for(const o of $(id).options)o.disabled=+o.value>limit;
      if(+display(id)>limit)$(id).value=limit;
    }
    const year=Math.max(+display('first'),Math.min(+display('year'),+display('last')));
    $('year').value=year;
    filtered=params();summary=summarize(rows,filtered);
    const metric=day===null?display('metric'):'count';
    const cuts=metric==='count'?[2,5,10,25,100]:metric==='days'?[2,4,8,16,32]:[2,3,5,10,15];
    rank=[...summary.grid.values()].sort((x,y)=>y[metric]-x[metric]||y.count-x.count||x.id-y.id);
    $('metric').disabled=day!==null;
    $('metric').hidden=day!==null;
    $('period').textContent=(day===null?date(filtered.first)+' – '+date(filtered.last):date(day)+' · Detecții')+' · '+selected('zone');
    $('ranklabel').textContent='Ordine descrescătoare · '+title[metric];
    const peak=rank.reduce((v,r)=>Math.max(v,r.streak),0);
    $('totals').innerHTML=[['Detecții pe hartă',summary.total],['Zile cu detecții',summary.days],['Celule active',rank.length],['Serie maximă într-o celulă',peak?peak+' '+label(peak,['zi','zile']):'—']].map(([l,v])=>'<span>'+l+'<b>'+fmt(v)+'</b></span>').join('');
    group.clearLayers();polygons.clear();
    for(const r of rank){
      const shape=L.polygon(corners(a.nodes,r.id),{stroke:false,fillColor:colors[scale(r[metric],cuts)],fillOpacity:.92,bubblingMouseEvents:false});
      shape.bindTooltip(()=>cellId(r.id)+' · '+title[metric]+' · '+fmt(r[metric]),{sticky:true});
      shape.on('click',()=>choose(r.id)).addTo(group);
      polygons.set(r.id,shape);
    }
    key('gridkey',cuts);page=0;highlight();calendar();updateUrl();
    if(recenter)fit();
  }
  $('months').onclick=e=>{
    const b=e.target.closest('button');if(!b)return;
    const t=+b.dataset.time;day=t===day?null:t;render();
  };
  $('rank').onclick=e=>{const b=e.target.closest('button');if(b)choose(+b.dataset.cell,true)};
  $('prev').onclick=()=>{page--;table()};$('next').onclick=()=>{page++;table()};
  $('clearCell').onclick=()=>choose(null);
  $('clearDay').onclick=()=>{day=null;render()};
  for(const id of controls)$(id).onchange=()=>{
    if(id==='source'||id==='light')subset();
    if(id==='first'&&+display(id)>+display('last'))$('last').value=display(id);
    if(id==='last'&&+display(id)<+display('first'))$('first').value=display(id);
    if(id==='year')selectYear();
    if(id!=='metric')day=null;
    if(['first','last','county','product','source','light'].includes(id))cell=null;
    render(id==='county');
  };
  $('reset').onclick=()=>location.assign('calendar.html');
  function metadata(){
    return {from:day===null?iso(filtered.first):iso(day),to:day===null?iso(filtered.last):iso(day),zone:display('zone'),
      county:display('county')||'RO',product:display('product')||'ALL',source:display("source")||"ALL",light:display("light")||"ALL",updated_utc:a.utc};
  }
  function props(r){
    return {cell:cellId(r.id),west_m_3035:Math.floor(r.id/1000)*5000,south_m_3035:r.id%1000*5000,
      detections:r.count,active_days:r.days,active_years:r.years,longest_run_days:r.streak,run_from:iso(r.start),run_to:iso(r.end),first:iso(r.first),last:iso(r.last),...metadata()};
  }
  $('gridCSV').onclick=()=>csv('grila-5km',Object.keys(props(rank[0]||{id:0,start:0,end:0,first:0,last:0})),rank.map(r=>Object.values(props(r))));
  $('geojson').onclick=()=>{
    const features=rank.map(r=>({type:'Feature',properties:props(r),geometry:{type:'Polygon',coordinates:[corners(a.nodes,r.id).map(([lat,lon])=>[lon,lat])]}}));
    const b=document.createElement('a');b.download='FireAtlas-5km.geojson';
    b.href=URL.createObjectURL(new Blob([JSON.stringify({type:'FeatureCollection',features})],{type:'application/geo+json'}));b.click();
    setTimeout(()=>URL.revokeObjectURL(b.href),60000);
  };
  $('daysCSV').onclick=()=>{
    const {zone,county,product}=metadata(),rows=[];
    for(let i=filtered.first;i<=filtered.last;i++)rows.push([iso(i),summary.calendar.get(i)??null,zone,county,product,cell?cellId(cell):'',metadata().source,metadata().light,a.utc]);
    csv('calendar',['date','detections','zone','county','product','cell','source','light','updated_utc'],rows);
  };
  const t=ordinal(query.get('day'));
  if(t>=params().first&&t<=params().last&&iso(t)===query.get('day')){day=t;$('year').value=iso(t).slice(0,4)}
  const candidate=+query.get('cell');
  if(a.rows.some(r=>r[1]===candidate))cell=candidate;
  render(true);
  setupStudy(a,query,()=>{map.invalidateSize();fit();updateUrl()});
}
start().catch(e=>{console.error(e);$('tool').hidden=true;$('status').textContent='Calendarul nu a putut fi încărcat. Reîncarcă pagina.'});

function setupStudy(a,query,restore){
  const ids=['sat','area','versus','kind'];
  const num=v=>v==null?'—':v.toLocaleString('ro-RO',{maximumFractionDigits:2});
  const short=m=>months[m].slice(0,3);
  const peaks=(values,op=Math.max)=>Math.max(...values)?values.flatMap((v,i)=>v===op(...values)?[short(i)]:[]).join(', '):'—';
  const recurring=r=>r.days>=30&&r.years>=3;
  for(const id of ['area','versus'])$(id).innerHTML=$('county').innerHTML;
  $('versus').value='GL';
  $('kind').innerHTML=$('source').innerHTML;
  $('kind').querySelector('[value="-1"]').remove();
  $('kind').value='exclude';
  for(const id of ids)if([...$(id).options].some(o=>o.value===query.get(id)))$(id).value=query.get(id);
  let map,layer,outline,sourceMap,border,marks;
  function locate(sources){
    if(!sourceMap){
      sourceMap=L.map('sourcemap',{zoomSnap:.25,minZoom:5,maxZoom:12,scrollWheelZoom:false,attributionControl:false});
      L.control.attribution({prefix:false}).addTo(sourceMap).addAttribution('NASA FIRMS · geo-spatial.org · Leaflet');
      border=L.geoJSON(JGJ,{style:{weight:.9,color:'#819199',fillOpacity:1,fillColor:'#faf9f2'}}).addTo(sourceMap);
      border.eachLayer(l=>l.bindTooltip(l.feature.properties.jud_name));
      marks=L.layerGroup().addTo(sourceMap);
      new ResizeObserver(()=>sourceMap.invalidateSize()).observe($('sourcemap'));
    }
    const bounds=border.getLayers().find(l=>l.feature.properties.code===display('area'))?.getBounds()||border.getBounds();
    sourceMap.invalidateSize();sourceMap.fitBounds(bounds,{padding:[10,10],maxZoom:9});
    marks.clearLayers();
    const points=new Map();
    for(const r of sources.slice().reverse()){
      const center=L.latLngBounds(corners(a.nodes,r.id)).getCenter();
      const marker=L.circleMarker(center,{radius:6,color:'white',weight:1,fillOpacity:.95,fillColor:recurring(r)?'#ce4208':'#166493'})
        .bindPopup(cellId(r.id)+' · '+r.days+' zile · '+r.years+' ani · '+r.count+' detecții').addTo(marks);
      points.set(r.id,marker);
    }
    $('hot').onclick=e=>{
      const b=e.target.closest('button');
      if(!b)return;
      const marker=points.get(+b.dataset.zone);
      sourceMap.setView(marker.getLatLng(),9,{animate:false});
      marker.openPopup();
      $('sourcemap').scrollIntoView({block:'center'});
    };
  }
  function draw(trends,years){
    const tones=['#173c90','#82b8d7','#c5c6c8','#f4ac79','#b72125'];
    const color=r=>r.q<=.05&&r.s!==0?(r.s>0?4:0):2+Math.sign(r.slope);
    const good=trends.filter(r=>r.q<=.05);
    $('result').textContent=years.length<10?'Sunt necesari cel puțin 10 ani eligibili. Alege Suomi NPP sau Aqua.':
      fmt(trends.length)+' celule testate · '+good.filter(r=>r.s>0).length+' creșteri și '+good.filter(r=>r.s<0).length+' scăderi cu q ≤ 0,05.';
    for(const id of ['trendmap','trendkey','series'])$(id).hidden=!trends.length;
    $('trendCSV').disabled=!trends.length;
    if(!trends.length)return;
    $('series').textContent='Selectează o celulă pentru panta Sen, p și q.';
    $('trendkey').innerHTML=['Scădere · q ≤ 0,05','Pantă negativă','Pantă zero','Pantă pozitivă','Creștere · q ≤ 0,05'].map((v,i)=>'<span><i style="background:'+tones[i]+'"></i>'+v+'</span>').join('');
    if(!map){
      map=L.map('trendmap',{preferCanvas:true,zoomSnap:.25,minZoom:5,maxZoom:13,scrollWheelZoom:false,attributionControl:false});
      L.control.attribution({prefix:false}).addTo(map).addAttribution('NASA FIRMS · geo-spatial.org · Leaflet');
      outline=L.geoJSON(JGJ,{interactive:false,style:{weight:.8,color:'#82949b',fillOpacity:1,fillColor:'#fffdf7'}}).addTo(map);
      layer=L.layerGroup().addTo(map);
      new ResizeObserver(()=>map.invalidateSize()).observe($('trendmap'));
    }
    map.invalidateSize();map.fitBounds(outline.getBounds(),{padding:[8,8]});
    layer.clearLayers();
    for(const r of trends){
      const label=cellId(r.id)+' · '+num(r.slope)+' detecții/an · p = '+r.p.toPrecision(3)+' · q = '+r.q.toPrecision(3);
      L.polygon(corners(a.nodes,r.id),{stroke:false,fillColor:tones[color(r)],fillOpacity:1})
        .bindTooltip(()=>label,{sticky:true}).on('click',()=>{
          $('series').textContent=label+' · '+years.map((y,i)=>y+' – '+r.counts[i]).join(' | ');
        }).addTo(layer);
    }
  }
  function refresh(){
    const q=new URLSearchParams({view:'research'});
    for(const id of ids)q.set(id,display(id));
    history.replaceState(null,'','?'+q);
    const sat=+display('sat'),kind=display('kind'),areas=['area','versus'];
    const {years,profiles,sources,trends}=analyze(a.rows,sat,kind,...areas.map(id=>a.counties.indexOf(display(id))));
    const meta=[a.platforms[sat],years.join('|'),a.utc];
    const fields=['platform','years_utc','updated_utc'];
    const area=i=>display(areas[i])||'RO';
    $('support').textContent=years.length+' ani cu detecții naționale în toate cele 12 luni · '+years.join(', ')+'. Arhiva standard până în 2025. Acoperirea zilnică locală poate varia.';
    $('recap').textContent=selected('area')+' · '+fmt(sources.length)+' celule cu tip 2 · '+sources.filter(recurring).length+' recurente · '+fmt(sources.reduce((s,r)=>s+r.count,0))+' detecții de tip 2';
    locate(sources);
    $('hot').innerHTML=sources.slice(0,10).map(r=>'<tr>'+['<button data-zone="'+r.id+'">'+cellId(r.id)+'</button>',r.days,r.years,r.count-r.night,r.night,recurring(r)?'Da':'Nu'].map(v=>'<td>'+v+'</td>').join('')+'</tr>').join('');
    $('sourceCSV').disabled=!sources.length;
    $('sourceCSV').onclick=()=>csv('surse-tip-2',[...fields,'area','cell','days','years','day_detections','night_detections','recurrent'],sources.map(r=>[...meta,area(0),cellId(r.id),r.days,r.years,r.count-r.night,r.night,recurring(r)]));
    $('profiles').innerHTML=profiles.map(({monthly:v},i)=>{
      const sum=m=>num(v[m]+v[m+1]+v[m+2]);
      return '<article style="--tone:'+(i?'#188599':'#df4d19')+'"><b>'+selected(areas[i])+'</b>Maxim · '+peaks(v)+' &nbsp; Minim · '+peaks(v,Math.min)+'<br>Martie–mai · '+sum(2)+' &nbsp; Iunie–august · '+sum(5)+'</article>';
    }).join('');
    const top=Math.max(1,...profiles.flatMap(p=>p.monthly));
    $('bars').innerHTML=months.map((m,i)=>'<div>'+short(i)+profiles.map(p=>'<i style="width:'+100*p.monthly[i]/top+'%"></i><span>'+num(p.monthly[i])+'</span>').join('')+'</div>').join('');
    $('annual').innerHTML='<thead><tr><th>An</th>'+areas.map(id=>'<th>'+selected(id)+'</th>').join('')+'</tr></thead><tbody>'+years.map((y,i)=>'<tr><td>'+y+'</td>'+profiles.map(p=>'<td>'+peaks(p.annual[i])+'</td>').join('')+'</tr>').join('')+'</tbody>';
    const reading=i=>profiles[0].series[i].key.split('-').reverse().join('.')+' · '+profiles[0].series[i].support+' ani · '+profiles.map((p,j)=>selected(areas[j])+' – '+num(p.series[i].mean)).join(' · ');
    const cuts=[.5,1,5,20,50];
    $('heat').innerHTML=profiles[0].series.map(({key,mean},i)=>{
      const m=+key.slice(0,2),d=+key.slice(3);
      return (d===1?'<span style="grid-column:1">'+short(m-1)+'</span>':'')+'<button data-index="'+i+'" title="'+reading(i)+'" aria-label="'+reading(i)+'" style="background:'+(mean?colors[scale(mean,cuts)]:'var(--bg)')+'"></button>';
    }).join('');
    $('heatkey').innerHTML='<span>Medie zilnică · fundal gol pentru zero sau date indisponibile</span>'+['(0 – 0,5)','≥ 0,5','≥ 1','≥ 5','≥ 20','≥ 50'].map((v,i)=>'<span><i style="background:'+colors[i]+'"></i>'+v+'</span>').join('');
    $('reading').textContent='Alege o dată din calendar.';
    $('heat').onclick=e=>{if(e.target.matches('button'))$('reading').textContent=reading(+e.target.dataset.index)};
    $('seasonCSV').onclick=()=>csv('sezonalitate',[...fields,'source','area','month_day','years_available','detections','mean'],profiles.flatMap((p,i)=>p.series.map(r=>[...meta,kind||'ALL',area(i),r.key,r.support,r.count,r.mean])));
    $('trendCSV').onclick=()=>csv('tendinte',[...fields,'source','cell','sen_per_year','S','p','q_bh',...years],trends.map(r=>[...meta,kind||'ALL',cellId(r.id),r.slope,r.s,r.p,r.q,...r.counts]));
    draw(trends,years);
  }
  function toggle(study){
    $('research').hidden=!study;$('tool').hidden=study;
    $('regular').setAttribute('aria-pressed',!study);$('study').setAttribute('aria-pressed',study);
    if(study)refresh();else restore();
  }
  for(const id of ids)$(id).onchange=refresh;
  $('study').onclick=()=>toggle(true);
  $('regular').onclick=()=>toggle(false);
  if(query.get('view')==='research')toggle(true);
}
