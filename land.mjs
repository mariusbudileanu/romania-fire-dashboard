import {csv} from './exports.mjs';
async function start(){
const response=await fetch('corine2018.json');
if(!response.ok)throw Error('HTTP '+response.status);
const db=await response.json();
if(db.rows.length!==24776||Object.keys(db.legend).length!==37)throw Error('Date incomplete');
for(const f of JGJ.features)db.regions[f.properties.code].shape=f.geometry;
document.getElementById('tool').hidden=false;
document.getElementById('status').hidden=true;
const codes=Object.keys(db.legend).map(Number);
const labels={},colors={};
for(const i of codes){labels[i]=i+' · '+db.legend[i][0];colors[i]=db.legend[i][1]}
const $=id=>document.getElementById(id),fmt=x=>x.toLocaleString('ro-RO',{maximumFractionDigits:2});
const map=L.map('map',{preferCanvas:true,scrollWheelZoom:false,zoomSnap:.25,maxZoom:16,attributionControl:false}),layer=L.layerGroup().addTo(map);
L.control.scale({imperial:false}).addTo(map);
const areas=Object.entries(db.regions).sort((a,b)=>a[1].name.localeCompare(b[1].name,'ro'));
for(const [id,r] of areas)$('county').add(new Option(r.name,id));
for(const i of codes)$('kind').add(new Option(labels[i],i));
let rows;
function display(){
 layer.clearLayers();
 const accept=i=>!$('group').value||String(i).startsWith($('group').value);
 for(const o of $('kind').options)o.disabled=!!o.value&&!accept(o.value);
 if($('kind').selectedOptions[0].disabled)$('kind').value='';
 const cc=$('county').value,s=$('sat').value,k=+$('kind').value,regions=areas.filter(([id])=>!cc||cc===id);
 const bounds=L.latLngBounds([]);
 for(const [id,a] of regions){
  const poly=L.geoJSON(a.shape,{style:{weight:1,color:'#657a85',fillOpacity:1,fillColor:'#fdfbf4'}}).bindTooltip(a.name).addTo(layer);
  bounds.extend(poly.getBounds());
 }
 map.fitBounds(bounds,{padding:[6,6],maxZoom:12,animate:false});
 rows=db.rows.filter(r=>r.cover&&accept(r.cover)&&(!cc||r.county===cc)&&(!s||s===r.platform)&&(!k||k===r.cover));
 for(const r of rows)L.circleMarker([r.lat,r.lon],{radius:cc?4:2.6,weight:.45,color:'#253035',fillOpacity:.86,fillColor:colors[r.cover]}).bindPopup(r.utc+' · '+r.platform+'<br>'+labels[r.cover]+' · '+fmt(r.frp_mw)+' MW<br>Pondere locală · '+(r.share==null?'indisponibilă':fmt(100*r.share)+'%')).addTo(layer);
 let area=0,html='';
 for(const i of codes){
  if(!accept(i))continue;
  const a=regions.reduce((v,[,r])=>v+r.areas[i],0);
  if(!a||k&&i!==k)continue;
  const n=rows.filter(v=>v.cover===i).length;
  area+=a;
  html+='<tr><td><i style="background:'+colors[i]+'"></i>'+labels[i]+'</td><td>'+n+'</td><td>'+(rows.length?fmt(100*n/rows.length):'—')+'</td><td>'+fmt(a)+'</td><td>'+fmt(100*n/a)+'</td></tr>';
 }
 $('rows').innerHTML=html||'<tr><td colspan="5">Clasă absentă din zona acoperită</td></tr>';
 const n=rows.length;
 $('totals').innerHTML=[['Detecții',n],['Zile active',new Set(rows.map(r=>r.utc.slice(0,10))).size],['Suprafață · km²',fmt(area)],['Detecții / 100 km²',area?fmt(100*n/area):'—']].map(([l,v])=>'<div><small>'+l+'</small><b>'+v+'</b></div>').join('');
 const counts=Array.from({length:12},(_,i)=>rows.filter(r=>r.month===i+1).length);
 $('bars').innerHTML=counts.map((v,i)=>'<div>'+v+'<span style="height:'+120*v/Math.max(1,...counts)+'px"></span>'+['Ian','Feb','Mar','Apr','Mai','Iun','Iul','Aug','Sep','Oct','Noi','Dec'][i]+'</div>').join('');
 const a=rows.filter(r=>r.majority!=null),same=a.filter(r=>r.majority===r.cover).length,mix=a.filter(r=>!r.majority).length;
 $('qa').textContent='Aceeași clasă majoritară · '+same+' | Altă clasă · '+(a.length-same-mix)+' | Fără majoritate · '+mix+' | Neevaluate · '+(n-a.length);
 $('csv').disabled=!n;
 const query=new URLSearchParams();
 for(const el of document.querySelectorAll('select'))if(el.value)query.set(el.id,el.value);
 history.replaceState(null,'',location.pathname+(query.size?'?'+query:''));

}
$('csv').onclick=()=>{
 if(!rows.length)return;
 const keys=Object.keys(rows[0]);
 csv('CORINE-2018',[...keys,'clasa_ro'],rows.map(r=>[...keys.map(k=>r[k]),db.legend[r.cover][0]]));
};
const params=new URLSearchParams(location.search);
for(const el of document.querySelectorAll('select')){
 if([...el.options].some(o=>o.value===params.get(el.id)))el.value=params.get(el.id);
 el.onchange=display;
}
$('reset').onclick=()=>{for(const el of document.querySelectorAll('select'))el.selectedIndex=0;display()};
display();

}
start().catch(e=>{
 console.error(e);
 document.getElementById('tool').hidden=true;
 const status=document.getElementById('status');
 status.hidden=false;status.textContent='Datele CORINE nu au putut fi încărcate. Reîncarcă pagina.';
});
