import {csv} from './exports.mjs';
const $=id=>document.getElementById(id);
const header=['utc','platform','lat','lon','frp_mw'];
const map=L.map('map',{preferCanvas:true,attributionControl:false});
const counties=L.geoJSON(JGJ,{style:{weight:1,color:'#889aaf',fillColor:'#fff',fillOpacity:1}}).addTo(map);
const points=L.layerGroup().addTo(map);
map.fitBounds(counties.getBounds());
let data=[],selected=[],request=0;

function parse(text){
 const [first,...rows]=text.trim().split(/\r?\n/).map(line=>line.split(',').map(v=>v.replace(/^"([^" ]*)"$/,'$1')).join(','));
 if(first!==header.join(',')||!rows.length)throw Error('Verifică antetul și prezența rândurilor.');
 const seen=new Set();
 return rows.map((line,i)=>{
   const [utc,sat,...values]=line.split(',');
   const [lat,lon,frp]=values.map(Number);
   if(!/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/.test(utc)||!Number.isFinite(Date.parse(utc))||
      new Date(utc).toISOString().replace('.000Z','Z')!==utc||!['S3A','S3B'].includes(sat)||
      values.length!==3||!values.every(x=>/^\d+(\.\d+)?$/.test(x)&&Number.isFinite(+x))||
      lat<43.61||lat>48.27||lon<20.25||lon>29.72||frp<0)throw Error('Valori nevalide la linia '+(i+2));
   const key=[utc,sat,lat,lon].join(',');
   if(seen.has(key))throw Error('Posibil duplicat sau revizie la linia '+(i+2));
   seen.add(key);
   return [utc,sat,lat,lon,frp];
 }).sort((a,b)=>a[0].localeCompare(b[0]));
}
function draw(){
 points.clearLayers();
 const a=$('start').value,b=$('end').value,s=$('sat').value;
 selected=data.filter(([utc,sat])=>(!s||s===sat)&&utc.slice(0,10)>=a&&utc.slice(0,10)<=b);
 $('save').disabled=!selected.length;
 if(!data.length)return;
 const power=selected.map(r=>r[4]).sort((a,b)=>a-b);
 const n=power.length,m=Math.floor(n/2);
 const median=(power[m]+power[Math.floor((n-1)/2)])/2;
 const years=new Set(selected.map(r=>r[0].slice(0,4))).size;
 $('status').textContent=!a||!b||a>b?'Verifică intervalul.':!n?'Selecție fără rânduri.':
   n+' detecții · '+years+' ani cu date · FRP mediană '+median.toLocaleString('ro-RO')+' MW · P95 '+power[Math.ceil(n*.95)-1].toLocaleString('ro-RO')+' MW';
 for(const [utc,sat,lat,lon,frp] of selected){
   L.circleMarker([lat,lon],{radius:5,weight:1,fillOpacity:.75,color:sat==='S3A'?'#00697b':'#ab390d'})
     .bindPopup(sat+' · '+utc+' · '+frp+' MW').addTo(points);
 }
}
$('file').onchange=async e=>{
 const file=e.target.files[0],id=++request;
 data=[];draw();
 try{
   if(!file||file.size>5242880)throw Error('Alege un CSV de maximum 5 MiB.');
   const text=await file.text();
   if(id!==request)return;
   data=parse(text);
   $('start').value=data[0][0].slice(0,10);
   $('end').value=data.at(-1)[0].slice(0,10);
   draw();
 }catch(error){if(id===request)$('status').textContent=error.message;}
};
for(const id of ['sat','start','end'])$(id).onchange=draw;
$('save').onclick=()=>csv('Sentinel-3',header,selected);
