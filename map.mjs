import {classify} from './analysis.mjs';
import {icon} from './icons.mjs';

export const layers={choro:'Județe',uat:'Localități (UAT)',grid:'Grilă 0,1°',points:'Simboluri proporționale',heat:'Hartă termică'};
export const metrics={count:'Număr de detecții',density:'Detecții / 100 km²',frp_mean:'FRP mediu (MW)',frp_max:'FRP maxim (MW)',frp_sum:'Sumă FRP (MW)'};
export const methods={jenks:'Jenks',quantile:'Cuantile',equal:'Intervale egale',manual:'Praguri manuale'};
export const fmt=(n,d=2)=>Number.isFinite(n)?n.toLocaleString('ro-RO',{maximumFractionDigits:d}):'—';
export const range=(a,b)=>a===b?String(a):a+'–'+b;
export const finite=Number.isFinite;
export const esc=t=>String(t??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
const palette=['#ffe9b9','#ffd291','#ffb461','#ff9141','#f86b28','#eb471d','#cd231d','#a20d21','#710e27'];
const power=['#fff1c8','#ffd99c','#ffb77a','#ff905e','#f46255','#df405d','#b82767','#861d65','#53185b'];
const delta=['#18558b','#489cd0','#a0d4ed','#f5f2e8','#ffb281','#e74e2a','#a61327'];
export const scaleColors=(n,m)=>{
 const p=m.startsWith('frp')?power:palette;
 return Array.from({length:n},(_,i)=>p[n===1?4:Math.round(i*7/(n-1))]);
};
export function scaleFor(state,a,b){
 const {metric,method,classes,manual,compare,deltaMode}=state;
 const lookup=new Map(b.map(r=>[r.id,r]));
 const diff=r=>finite(r?.[metric])&&finite(lookup.get(r.id)?.[metric])?r[metric]-lookup.get(r.id)[metric]:null;
 const value=compare&&deltaMode?diff:r=>r?.[metric]??null;
 const values=[...a,...(compare&&!deltaMode?b:[])].map(value).filter(finite);
 const min=Math.min(...values),max=Math.max(...values);
 if(compare&&deltaMode){
   const M=Math.max(Math.abs(min),Math.abs(max));
   return {value,min,max,colors:delta,breaks:[-M*2/3,-M/3,0,M/3,M*2/3,M],
     color:v=>v===0?delta[3]:delta[3+Math.sign(v)*Math.ceil(3*Math.abs(v)/M)],M};
 }
 const breaks=classify(values,method,classes,manual);
 const colors=scaleColors(breaks.length,metric);
 return {value,min,max,breaks,colors,color:v=>colors[breaks.findIndex(b=>v<=b)]};
}
export function legendContent(s,scale){
 const {min,max,colors,breaks,M}=scale;
 const title=metrics[s.metric];
 if(!finite(min))return '<b>Fără date în selecție</b>';
 if(s.layer==='heat')return `<b>Semnal relativ · ${title}</b><div class="heat-ramp"></div><div class="ends">Slab<span>Puternic</span></div><small>Centre de celule · rază 18 px · dependent de zoom</small>`;
 if(s.compare&&s.deltaMode)return `<b>Diferență A − B · ${title}</b><div class="ramp">${colors.map(c=>`<i style="background:${c}"></i>`).join('')}</div><div class="ends">−${fmt(M)}<span>0</span><span>+${fmt(M)}</span></div><small>Limite simetrice la ⅓ și ⅔ · gri fără pereche</small>`;
 const d=s.metric==='count'&&breaks.every(Number.isInteger)?0:2;
 return `<div class="leg-title"><b>${title}</b><span>${methods[s.method]}</span></div><div class="ramp">${colors.map((c,i)=>`<i title="${i?'&gt; '+fmt(breaks[i-1],5)+' · ':''}≤ ${fmt(breaks[i],5)}" style="background:${c}"></i>`).join('')}</div>
 <div class="ticks"><span>${fmt(min,d)}</span>${breaks.map(v=>`<span>${fmt(v,d)}</span>`).join('')}</div>
 ${s.layer==='points'?'<small>Centre de celule · rază 1–14 px</small>':''}`;
}
const names=[
 [48.72,25.9,'UCRAINA'],[46.96,19.24,'UNGARIA'],[44.14,20.23,'SERBIA'],[42.99,25.16,'BULGARIA'],[47.25,28.69,'MOLDOVA'],[44.36,30.18,'Marea Neagră']
];
const country=[[43.6,20.2],[48.28,29.74]];
const dark=()=>document.documentElement.dataset.theme==='dark';
function landStyle(f){
 const water=dark()?'#233d53':'#aecfe3';
 const k=f.properties.kind;
 if(['sea','lake'].includes(k))return {fillColor:water,fillOpacity:1,stroke:false};
 if(k==='border')return {color:dark()?'#73879b':'#9b9a91',weight:1.15,dashArray:'4 3',opacity:.8,fill:false};
 return {color:water,weight:k==='danube'?2:1,opacity:.88};
}
const canvasOpts={padding:.22};
const idOf=f=>f.properties.siruta||f.properties.code;
const label=(map,pos,name,cls)=>L.marker(pos,{interactive:false,keyboard:false,icon:L.divIcon({html:esc(name),className:cls,iconSize:null})});
export class Atlas {
 constructor(context,actions){
  this.actions=actions;
  this.views=['map','map-b'].map((id,i)=>{
    const map=L.map(id,{preferCanvas:true,zoomControl:false,attributionControl:false,minZoom:4,maxZoom:14,zoomSnap:.05,zoomDelta:.75,zoomAnimation:false,fadeAnimation:false,maxBounds:[[37,10],[54,40]]});
    map.createPane('base').style.zIndex=230;
    map.getPane('base').style.pointerEvents='none';
    L.imageOverlay('basemap/relief.webp',[[38,12],[53,38]],{pane:'tilePane',opacity:.9,className:'relief',interactive:false}).addTo(map);
    const relief=L.geoJSON(context,{pane:'base',renderer:L.canvas({pane:'base'}),style:landStyle,interactive:false}).addTo(map);
    const labels=L.layerGroup(names.map(([lat,lon,t])=>label(map,[lat,lon],t,t.includes(' ')?'sea-label':'land-label'))).addTo(map);
    const result={map,relief,labels,renderer:L.canvas(canvasOpts),data:L.layerGroup().addTo(map)};
    map.on('moveend',()=>{
      if(this.busy||!this.state)return;
      if(this.dual){
        this.busy=true;
        this.views[1-i].map.setView(map.getCenter(),map.getZoom(),{animate:false});
        this.busy=false;
      }
      this.actions.move(map.getCenter(),map.getZoom());
    });
    map.on('click',e=>{
      if(!this.drawing)return;
      if(!this.corner){
        this.corner=e.latlng;
        this.box=L.rectangle([this.corner,this.corner],{weight:2,dashArray:'5 4',color:'#227ed0',interactive:false}).addTo(map);
        this.actions.hint('Alege colțul opus al dreptunghiului');
      }else{
        const bounds=L.latLngBounds(this.corner,e.latlng);
        this.cancelBox();
        const ids=this.features.filter(f=>bounds.contains(L.geoJSON(f).getBounds().getCenter())).map(idOf);
        if(ids.length)this.actions.box(ids);else this.actions.hint('Niciun centru de încadrare în zonă');
      }
    });
    map.on('mousemove',e=>{if(this.box)this.box.setBounds([this.corner,e.latlng]);});
    map.on('zoomend',()=>{map.getContainer().classList.toggle('zoom-far',map.getZoom()<5.8);});
    return result;
  });
  this.main=this.views[0].map;
  L.control.scale({position:'bottomright',imperial:false,maxWidth:105}).addTo(this.main);
 }
 cancelBox(){
  this.box?.remove();this.box=this.corner=null;this.drawing=false;
  document.getElementById('maps').classList.remove('boxing');
 }
 startBox(){this.cancelBox();this.drawing=true;document.getElementById('maps').classList.add('boxing');}
 fit(bounds=country){
   const compact=this.main.getSize().x<600;
   this.main.fitBounds(bounds,{animate:false,maxZoom:11,paddingTopLeft:[compact?17:44,compact?54:78],paddingBottomRight:[compact?17:44,compact?65:76]});
 }
 zoomTo(ids){
   const selected=this.features.filter(f=>ids.includes(idOf(f)));
   if(selected.length)this.fit(L.geoJSON(selected).getBounds());
 }
 live(points){
   if(points.length)this.fit(L.latLngBounds(points.map(p=>[p.lat,p.lon])));
   else this.fit();
 }
 render(s,a,b,geo,live,reset){
   this.cancelBox();
   const dual=s.compare&&!s.deltaMode&&s.tab==='map';
   const changed=this.dual!==dual;
   this.dual=dual;this.state=s;this.busy=true;
   document.getElementById('map-b').hidden=!dual;
   document.getElementById('maps').classList.toggle('dual',dual);
   this.features=geo.features;
   const scale=scaleFor(s,a,b);
   this.views.forEach((v,i)=>{
     v.data.clearLayers();
     v.map.closePopup();
     if(!dual&&i)return;
     v.map.invalidateSize({animate:false,pan:false});
     v.relief.setStyle(landStyle);
     if(!i){
       if(reset&&s.view)v.map.setView([s.view[0],s.view[1]],s.view[2]);
       else if(changed||!v.map.getZoom()||reset)this.fit();
     }else v.map.setView(this.main.getCenter(),this.main.getZoom(),{animate:false});
     if(s.tab==='live')this.recent(v,live);
     else this.thematic(v,i?b:a,scale,geo);
   });
   this.busy=false;
   return scale;
 }
 recent(v,points){
   const {map,data,renderer}=v;
   data.addLayer(L.geoJSON(JGJ,{renderer,interactive:false,style:{weight:1,color:'#768aa3',fillOpacity:.05}}));
   for(const p of points){
     const c=['#138574','#2583c9','#edae23','#f0652f','#bf1728'][[2,5,15,50,Infinity].findIndex(x=>p.frp<=x)];
     const marker=L.circleMarker([p.lat,p.lon],{renderer,radius:Math.min(18,4+Math.sqrt(p.frp)*1.2),weight:1.5,color:'white',fillColor:c,fillOpacity:.92});
     marker.bindTooltip(`<b>${esc(p.uat||p.jud)}</b> · ${fmt(p.frp)} MW<br>${esc(p.date)} · ${esc(p.src)}`);
     marker.on('click',()=>this.actions.point(p));
     data.addLayer(marker);
   }
 }
 thematic(v,rows,scale,geo){
   const s=this.state,{map,data,renderer}=v, {max,color,value}=scale;
   const byId=new Map(rows.map(r=>[r.id,r]));
   const selected=new Set(s.ids);
   const nameFor=f=>f.properties.name||f.properties.jud_name;
   const format=r=>finite(value(r))?fmt(value(r)):'Fără date';
   const tooltip=(r,name)=>`<strong>${esc(name)}</strong><br>${s.compare&&s.deltaMode?'Δ ':''}${metrics[s.metric]} · ${format(r)}`;
   if(['choro','uat'].includes(s.layer)){
     const style=f=>{
       const id=idOf(f),x=value(byId.get(id)),active=selected.has(id);
       return {fill:true,fillColor:finite(x)?color(x):'#949ca6',fillOpacity:finite(x)?s.opacity:.52,
         weight:active?3:s.layer==='uat'?.45:1.35,color:active?'#153b59':dark()?'#1a2636':'#fffaf3',opacity:active?1:.95};
     };
     const shapes=L.geoJSON(geo,{renderer,style,bubblingMouseEvents:true,onEachFeature:(f,l)=>{
       const id=idOf(f),r=byId.get(id);
       l.bindTooltip(()=>tooltip(r,nameFor(f)),{sticky:true});
       l.on('click',e=>{if(!this.drawing)this.actions.select(id,e.originalEvent?.shiftKey);});
       l.on('mouseover',()=>l.setStyle({color:'#344760',weight:2.4}));
       l.on('mouseout',()=>l.setStyle(style(f)));
     }});
     data.addLayer(shapes);
     shapes.eachLayer(l=>{
       const id=idOf(l.feature);
       if(selected.has(id))l.bringToFront();
       if(s.layer==='choro'&&s.labels){
         const pos=id==='IF'?[44.684,26.15]:id==='B'?[44.425,26.1]:l.getCenter();
         const val=value(byId.get(id));
         const white=finite(val)&&colorsDark(color(val))&&s.opacity>.58;
         data.addLayer(label(map,pos,id,'county-label'+(white?' white':'')+(selected.has(id)?' picked':'')));
       }
     });
     return;
   }
   data.addLayer(L.geoJSON(JGJ,{renderer,interactive:false,style:{color:dark()?'#a1aec4':'#6d7376',weight:1.2,fillOpacity:.04}}));
   if(s.layer==='heat'){
     const pts=rows.filter(r=>value(r)>0).map(r=>[r.lat,r.lon,Math.sqrt(value(r)/max)]);
     if(pts.length){
       const heat=L.heatLayer(pts,{radius:18,blur:20,minOpacity:.015,maxZoom:8,gradient:{.05:'#ffd467',.36:'#ff941f',.68:'#ef4118',1:'#910d25'}});
       data.addLayer(heat);heat._canvas.style.opacity=s.opacity;
     }
     return;
   }
   for(const r of rows){
     const n=value(r);
     if(!finite(n))continue;
     const opts={renderer,weight:s.layer==='points'?0.6:0,color:'#fff',fillColor:color(n),fillOpacity:s.opacity};
     const l=s.layer==='points'?L.circleMarker([r.lat,r.lon],{...opts,radius:Math.max(1,14*Math.sqrt(n/(max||1)))})
       :L.rectangle([[r.lat-.05,r.lon-.05],[r.lat+.05,r.lon+.05]],opts);
     l.bindTooltip(()=>tooltip(r,r.name),{sticky:true});
     l.bindPopup(()=>tooltip(r,r.name)+'<br>Centru de celulă · 0,1°<br>Detecții · '+fmt(r.count)+'<br>FRP mediu · '+fmt(r.frp_mean)+' MW');
     data.addLayer(l);
   }
 }
}
function colorsDark(hex){
 const [r,g,b]=hex.slice(1).match(/../g).map(x=>parseInt(x,16));
 return .299*r+.587*g+.114*b<140;
}
