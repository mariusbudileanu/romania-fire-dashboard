const $=id=>document.getElementById(id),fmt=n=>n.toLocaleString('ro-RO',{maximumFractionDigits:2}),dt=s=>s.slice(0,16).replace('T',' '),hours=m=>Math.floor(m/60)+' h '+m%60+' min';
const names={N:'Suomi NPP',N20:'NOAA-20',N21:'NOAA-21',Aqua:'Aqua',Terra:'Terra'};
const norm=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const colors=['#286498','#d84a12','#852571'];
const prudent=r=>r[14]&&!r[15]&&r[5]>1;
const kind=r=>r[15]?2:prudent(r)?0:1;
const modes={robust:prudent,chain:r=>r[15],stable:r=>r[14],one:r=>r[5]==1,multi:r=>r[6].includes('|')};
function save(file,cols,rows){
 const join=row=>row.map(v=>'"'+String(v).replaceAll('"','""')+'"').join(',');
 const a=document.createElement('a');
 a.href=URL.createObjectURL(new Blob(['\ufeff',[cols,...rows].map(join).join('\r\n')],{type:'text/csv;charset=utf-8'}));
 a.download=file+'.csv';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),10000);
}
async function start(){
 const response=await fetch('events.bin');
 if(!response.ok)throw Error('HTTP '+response.status);
 const db=await new Response(response.body.pipeThrough(new DecompressionStream('gzip'))).json();
 const all=db.events;
 const units=r=>r[11].split('|').map(id=>db.units[id]+' ('+id+')').join(', ');
 for(const r of all)r.key=norm(r[0]+' '+units(r));
 $('matrix').innerHTML=db.results.map(r=>'<tr class="'+(r.m==1500&&r.h==12?'picked':'')+'">'+['m','h','groups','points','isolated','groups3','over_time','largest'].map(k=>'<td>'+fmt(+r[k])+'</td>').join('')+'</tr>').join('');
 $('loading').hidden=true;$('events').hidden=false;
 for(let y=2025;y>=2000;y--)$('year').add(new Option(y,y));
 for(const c of db.area.features.map(x=>x.properties).sort((a,b)=>a.jud_name.localeCompare(b.jud_name,'ro')))$('county').add(new Option(c.jud_name,c.code));
 const map=L.map('map',{preferCanvas:true,zoomSnap:.25,scrollWheelZoom:false,attributionControl:false,maxZoom:16,minZoom:4});
 L.control.scale({imperial:false}).addTo(map);
 const outline=L.geoJSON(db.area,{style:{weight:.9,color:'#819199',fillOpacity:1,fillColor:'#fdfbf4'}}).addTo(map);
 outline.eachLayer(l=>l.bindTooltip(l.feature.properties.jud_name));
 const marks=L.layerGroup().addTo(map);
 new ResizeObserver(()=>map.invalidateSize()).observe($('map'));
 let rows,page=0,active=null;
 const val=id=>$(id).value;
 const legend=labels=>$('legend').innerHTML=labels.map((v,i)=>'<span><i style="background:'+colors[i]+'"></i>'+v+'</span>').join('');
 function table(){
  $('list').innerHTML=rows.slice(page*12,page*12+12).map((r,i)=>'<tr data-index="'+(page*12+i)+'" class="'+(r===active?'current':'')+'"><td><button>'+r[0]+'</button></td>'+[dt(r[1]),r[10],r[4],r[5],hours(r[3]),fmt(r[7]),fmt(r[9]/1000),r[14]?'Da':'Nu'].map(v=>'<td>'+v+'</td>').join('')+'</tr>').join('');
  $('page').textContent=rows.length?(page+1)+' / '+Math.ceil(rows.length/12):'Fără rezultate';
  $('prev').disabled=!page;$('next').disabled=(page+1)*12>=rows.length;$('download').disabled=!rows.length;
 }
 let ticker=null;
 function stop(){
  clearInterval(ticker);ticker=null;$('play').textContent='Redă';
 }
 function geometry(r){
  if(!r[18].length)return [];
  const [indices,[center,u,v]]=r[18];
  const ellipse=Array.from({length:49},(_,i)=>center.map((a,j)=>a+u[j]*Math.cos(i*Math.PI/24)+v[j]*Math.sin(i*Math.PI/24)));
  return [indices.map(i=>r[17][i].slice(0,2)),ellipse];
 }
 function explore(r){
  stop();
  $('lab').hidden=false;
  const pts=r[17],shape=geometry(r),block=db.pool[r[19]],base=r[20];
  const frames=[...new Set(pts.map(p=>p[2]))];
  const last=frames.length-1,slider=$('frame');
  slider.max=last;slider.value=last;slider.disabled=$('play').disabled=!last;
  $('radius').selectedIndex=$('gap').selectedIndex=1;
  $('shape').disabled=!shape.length;$('shape').value='';
  $('shapeNote').textContent=shape.length?'':'Geometrii indisponibile pentru puncte insuficiente, coincidente sau coliniare.';
  const palette={N:'#00689c',N20:'#b02e64',N21:'#00816a',Aqua:'#a64900',Terra:'#673ca0'};
  const readings=new Map();
  for(const [lat,lon,t,s,p] of pts){
   const key=t+s;
   if(!readings.has(key))readings.set(key,{t,s,max:0,sum:0,n:0});
   const v=readings.get(key);v.sum+=p;v.n++;v.max=Math.max(v.max,p);v.mean=v.sum/v.n;
  }
  const obs=[...readings.values()];
  $('satkey').innerHTML=r[6].split('|').map(s=>'<span><i style="background:'+palette[s]+'"></i>'+names[s]+'</span>').join('');
  $('powerRows').innerHTML=obs.map(v=>'<tr><td><button data-frame="'+frames.indexOf(v.t)+'">'+dt(v.t)+'</button></td>'+[names[v.s],v.n,fmt(v.max),fmt(v.mean),fmt(v.sum)].map(x=>'<td>'+x+'</td>').join('')+'</tr>').join('');
  const x=t=>last?62+796*(Date.parse(t+'Z')-Date.parse(r[1]))/(60000*r[3]):460;
  function chart(){
   const stat=val('stat'),top=Math.max(1,...obs.map(v=>v[stat]));
   let svg='<svg viewBox="0 0 920 235" style="width:100%;min-width:570px" aria-label="FRP după momentul observației UTC">';
   for(let j=0;j<=4;j++){
    const y=188-42*j;
    svg+='<path stroke="#d8e1e9" d="M60 '+y+'H860"/><text x="54" text-anchor="end" y="'+(y+5)+'">'+fmt(top*j/4)+'</text>';
   }
   for(const t of new Set([frames[0],frames[last]]))svg+='<text x="'+x(t)+'" y="218" text-anchor="'+(!last?'middle':t===frames[0]?'start':'end')+'">'+dt(t)+'</text>';
   svg+='<path id="cursor" stroke="#435368" stroke-dasharray="4 3" d="M0 10V190" transform="translate('+x(frames[+slider.value])+',0)"/>';
   for(const v of obs)svg+='<circle data-frame="'+frames.indexOf(v.t)+'" cx="'+x(v.t)+'" cy="'+(188-168*v[stat]/top)+'" r="6" fill="'+palette[v.s]+'" stroke="white" opacity=".85"><title>'+dt(v.t)+' UTC · '+names[v.s]+' · '+fmt(v[stat])+' MW</title></circle>';
   $('plot').innerHTML=svg+'</svg>';
  }
  $('stat').onchange=chart;chart();
  let comparing=false;
  function draw(fit=false){
   const i=+slider.value,t=frames[i],mode=val('shape');
   marks.clearLayers();
   const bounds=L.latLngBounds(pts.map(p=>p.slice(0,2)));
   if(shape.length)for(const [j,key] of ['hull','ellipse'].entries()){
    if(mode===key||mode==='both'){
     const poly=L.polygon(shape[j],{color:j?'#7536b6':'#00735f',weight:3,fillOpacity:.07,dashArray:j?'6 4':null,interactive:false}).addTo(marks);
     bounds.extend(poly.getBounds());
    }
   }
   let count=0,current=0;
   for(const [lat,lon,time,s,p,id] of pts){
    if(time>t)continue;
    count++;if(time===t)current++;
    L.circleMarker([lat,lon],{radius:time===t?6:4,weight:1,color:'white',fillColor:time===t?'#d6490c':'#236398',fillOpacity:.87})
     .bindTooltip(dt(time)+' UTC · '+names[s]+' · '+fmt(p)+' MW · '+db.units[id]).addTo(marks);
   }
   if(fit||comparing)map.fitBounds(bounds,{padding:[22,22],maxZoom:14,animate:false});
   comparing=false;
   $('maptitle').textContent=r[0];$('cursor').setAttribute('transform','translate('+x(t)+',0)');
   $('moment').textContent=dt(t)+' UTC · '+(i+1)+' / '+frames.length+' · '+current+' detecții la acest minut · '+count+' cumulate';
   $('summary').textContent='Grup inițial · '+pts.length+' detecții la 1,5 km / 12 h';
   legend(['Anterioare','Minutul selectat']);
  }
  function reveal(){
   if($('map').getBoundingClientRect().top<0||$('map').getBoundingClientRect().bottom>innerHeight)$('maptitle').scrollIntoView();
  }
  function jump(i){stop();slider.value=i;draw()}
  slider.oninput=()=>jump(slider.value);
  $('plot').onclick=$('powerRows').onclick=e=>{const el=e.target.closest('[data-frame]');if(el){jump(el.dataset.frame);reveal()}};
  $('whole').onclick=()=>{stop();slider.value=last;draw(true)};
  $('shape').onchange=()=>{stop();draw(true);reveal()};
  function play(){
   reveal();
   if(+slider.value===last)slider.value=0;
   draw();$('play').textContent='Pauză';
   ticker=setInterval(()=>{slider.value=+slider.value+1;draw();if(+slider.value===last)stop()},+val('speed'));
  }
  $('play').onclick=()=>ticker?stop():play();
  $('speed').onchange=()=>{if(ticker){stop();play()}};
  function compare(){
   stop();comparing=true;marks.clearLayers();
   const col=2+3*$('radius').selectedIndex+$('gap').selectedIndex;
   const ids=new Set(block.filter(p=>p[6]===base).map(p=>p[col]));
   const parts=new Map(),bounds=L.latLngBounds([]);
   for(const p of block)if(ids.has(p[col])){
    if(!parts.has(p[col]))parts.set(p[col],[]);
    parts.get(p[col]).push(p);
   }
   let total=0,singles=0,largest=0,j=0;
   for(const part of parts.values()){
    const color='hsl('+((j++*137+199)%360)+',74%,40%)';
    total+=part.length;largest=Math.max(largest,part.length);if(part.length===1)singles++;
    for(const p of part){
     const pos=p.slice(0,2),added=p[6]!==base;
     bounds.extend(pos);
     L.circleMarker(pos,{radius:5,weight:added?2:1,color:added?'#142133':'white',fillColor:color,fillOpacity:.9})
      .bindTooltip('Componenta '+j+' · '+part.length+' detecții'+(added?' · punct adăugat':'')).addTo(marks);
    }
   }
   map.fitBounds(bounds,{padding:[22,22],maxZoom:14,animate:false});
   $('maptitle').textContent=val('radius')+' / '+val('gap');
   $('summary').textContent=parts.size+' componente · '+singles+' izolate · '+total+' detecții · '+(total-pts.length)+' adăugate · maxim '+largest+' într-o componentă';
   $('legend').textContent=$('summary').textContent;
   $('moment').textContent='Mod comparativ · Redarea revine la grupul inițial.';
  }
  $('radius').onchange=$('gap').onchange=compare;
  $('compare').onclick=()=>{compare();reveal()};
  draw(true);
 }

 function overview(){
  stop();$('lab').hidden=true;
  active=null;marks.clearLayers();
  $('maptitle').textContent='Grupuri · '+val('year');$('back').disabled=true;
  const county=outline.getLayers().find(l=>l.feature.properties.code===val('county'));
  const bounds=county?county.getBounds():outline.getBounds();
  for(const r of rows.slice().reverse()){
   const pos=[r[12],r[13]];
   if(county)bounds.extend(pos);
   L.circleMarker(pos,{radius:Math.min(11,2+Math.log2(r[4])),weight:.65,color:'#fff',fillColor:colors[kind(r)],fillOpacity:.84})
   .bindTooltip(()=>r[0]+' · '+r[4]+' detecții').on('click',()=>pick(r)).addTo(marks);
  }
  map.fitBounds(bounds,{padding:[10,10],animate:false});
  legend(['Selecție prudentă','Alte grupuri','De verificat']);
  $('info').innerHTML='<div class="eyebrow">LECTURA HĂRȚII</div><h2>'+(rows.length?'Alege un grup':'Niciun grup în selecție')+'</h2><p>'+(rows.length?'Selectează un cerc sau un cod din tabel pentru pozițiile pixelilor, succesiunea observațiilor și puterea radiativă.':'Schimbă filtrele sau resetează selecția.')+'</p><p>Cercul indică media coordonatelor detecțiilor. Dimensiunea lui crește logaritmic cu numărul de detecții.</p><p><b>Selecție prudentă</b> · membri identici la pragurile de control, cel puțin două combinații satelit–minut, maximum 12 ore și 3 km diametru.</p><p class="notice">Un grup extins poate reuni focare distincte. Un grup compact poate proveni dintr-o singură trecere a satelitului.</p>';
  table();
 }
 function pick(r){
  active=r;page=Math.floor(rows.indexOf(r)/12);table();marks.clearLayers();
  $('maptitle').textContent=r[0];$('back').disabled=false;
  const times=new Map(),pts=r[17];
  for(const [lat,lon,t,s,p,id] of pts){
   const key=dt(t)+' · '+names[s];
   times.set(key,(times.get(key)||0)+1);
  }
  explore(r);
  $('info').innerHTML='<div class="eyebrow">'+r[10]+' · '+(r[14]?'MEMBRI STABILI':'SENSIBIL LA PRAGURI')+'</div><h2>'+r[4]+' detecții · '+r[5]+' achiziții</h2><p>'+dt(r[1])+' → '+dt(r[2])+' UTC<br>Interval observat · '+hours(r[3])+' · '+fmt(r[9]/1000)+' km diametru</p><p>FRP maxim · <b>'+fmt(r[7])+' MW</b> &nbsp; Mediu · '+fmt(r[8])+' MW</p><p>'+r[6].split('|').map(x=>names[x]).join(', ')+'</p><p class="muted">'+units(r)+'</p>'+(r[15]?'<p class="notice">De verificat · peste 12 ore sau 3 km. Legăturile succesive pot uni focare distincte.</p>':'')+'<div id="times"><table>'+[...times].map(([k,v])=>'<tr><td>'+k+'</td><td>'+v+'</td></tr>').join('')+'</table></div><button class="primary" id="tools">Evoluție și comparații ↓</button><button id="points">CSV detecții</button>';
  $('tools').onclick=()=>$('lab').scrollIntoView();
  $('points').onclick=()=>save(r[0],['event','lat','lon','utc','platform','frp_mw','siruta'],pts.map(([a,b,t,...rest])=>[r[0],a,b,t+':00Z',...rest]));
 }
 function refresh(){
  const y=val('year'),cc=val('county'),mode=modes[val('mode')],k=+val('sort'),q=norm(val('search').trim());
  rows=all.filter(r=>r[1].startsWith(y)&&(!cc||r[10].split('|').includes(cc))&&(!mode||mode(r))&&r.key.includes(q));
  rows.sort((a,b)=>k===1?b[1].localeCompare(a[1]):b[k]-a[k]);
  page=0;
  $('stats').innerHTML=[['Grupuri candidate',rows.length],['Detecții în grupuri',rows.reduce((s,r)=>s+r[4],0)],['Selecție prudentă',rows.filter(prudent).length],['De verificat',rows.filter(modes.chain).length]].map(([k,v])=>'<div><small>'+k+'</small><b>'+fmt(v)+'</b></div>').join('');
  overview();
 }
 function reset(){for(const id of ['year','county','mode','sort'])$(id).selectedIndex=0;$('search').value=''}
 $('examples').onclick=e=>{const id=e.target.dataset.id;if(!id)return;reset();$('year').value=id.slice(2,6);$('search').value=id;refresh();pick(rows[0])};
 $('list').onclick=e=>{const tr=e.target.closest('tr');if(tr){pick(rows[+tr.dataset.index]);$('maptitle').scrollIntoView({block:'start'})}};
 $('back').onclick=overview;
 $('prev').onclick=()=>{page--;table()};$('next').onclick=()=>{page++;table()};
 $('download').onclick=()=>save('FireAtlas-grupuri-'+val('year'),db.names,rows.map(r=>r.slice(0,17)));
 $('reset').onclick=()=>{reset();refresh()};
 for(const id of ['year','county','mode','sort'])$(id).onchange=refresh;
 let timer;$('search').oninput=()=>{clearTimeout(timer);timer=setTimeout(refresh,240)};
 for(const id of ['events','study'])$(id+'Tab').onclick=()=>{
  stop();for(const v of ['events','study']){$(v).hidden=id!==v;$(v+'Tab').setAttribute('aria-pressed',id===v)}
  if(id==='events')map.invalidateSize();
 };
 const link=new URLSearchParams(location.search).get('event');
 const match=link&&all.find(r=>r[0]===link);
 if(match){$('year').value=link.slice(2,6);$('search').value=link}
 refresh();
 if(match)pick(match);
}
start().catch(e=>{console.error(e);$('loading').hidden=false;$('loading').textContent='Eroare la deschidere. Folosește o versiune recentă de Chrome, Firefox sau Edge.'})
