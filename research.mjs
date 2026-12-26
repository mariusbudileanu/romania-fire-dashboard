import {iso,ordinal} from './persistence.mjs';

export function accepts(code,source,light=''){
  const kind=code%5;
  if(light && (code%10>=5?'N':'D')!==light)return false;
  return !source || (source==='exclude'?kind!==3:kind===Number(source)+1);
}

// Two-sided normal tail, via the complementary error function (Numerical Recipes).
function probability(z){
  const x=Math.abs(z)/Math.SQRT2,t=1/(1+x/2);
  const a=[1.00002368,.37409196,.09678418,-.18628806,.27886807,-1.13520398,1.48851587,-.82215223,.17087277];
  return Math.min(1,t*Math.exp(-x*x-1.26551223+t*a.reduceRight((s,v)=>v+t*s,0)));
}
export function trend(years,counts){
  const n=years.length,slopes=[],ties=new Map();
  let s=0;
  for(let i=0;i<n;i++){
    ties.set(counts[i],(ties.get(counts[i])||0)+1);
    for(let j=0;j<i;j++){
      const delta=counts[i]-counts[j];
      s+=Math.sign(delta);
      slopes.push(delta/(years[i]-years[j]));
    }
  }
  slopes.sort((a,b)=>a-b);
  const mid=slopes.length>>1;
  const slope=(slopes[mid]+slopes[(slopes.length-1)>>1])/2;
  const term=k=>k*(k-1)*(2*k+5);
  const variance=(term(n)-[...ties.values()].reduce((v,k)=>v+term(k),0))/18;
  return {slope,s,p:Math.abs(s)<=1?1:probability((Math.abs(s)-1)/Math.sqrt(variance))};
}
export function adjust(rows){
  rows.sort((a,b)=>a.p-b.p||a.id-b.id);
  let q=1;
  for(let i=rows.length-1;i>=0;i--)rows[i].q=q=Math.min(q,rows[i].p*rows.length/(i+1));
  return rows;
}
const dates=Array.from({length:ordinal('2026-01-01')},(_,i)=>iso(i));
export const days=dates.slice(0,366).map(d=>d.slice(5));
const starts=[2001,2003,2013,2019,2024];
export function analyze(rows,platform,source,county,compare){
  const months=new Map(),cells=new Map(),staticCells=new Map();
  for(const [t,id,tag,n,code] of rows){
    if(Math.floor(code/10)!==platform)continue;
    const d=dates[t>>1];
    if(!d||+d.slice(0,4)<starts[platform])continue;
    const y=+d.slice(0,4);
    if(!months.has(y))months.set(y,new Set());
    months.get(y).add(d.slice(5,7));
  }
  const years=[...months].filter(([,v])=>v.size===12).map(([y])=>y).sort((a,b)=>a-b);
  const index=new Map(years.map((y,i)=>[y,i]));
  const profiles=[county,compare].map(area=>({area,daily:new Map(),annual:years.map(()=>Array(12).fill(0))}));
  for(const [t,id,tag,n,code] of rows){
    if(Math.floor(code/10)!==platform)continue;
    const day=t>>1,d=dates[day];
    if(!d)continue;
    const y=+d.slice(0,4),i=index.get(y),area=tag>>2;
    if(i===undefined)continue;
    if(code%5===3 && (county<0||county===area)){
      if(!staticCells.has(id))staticCells.set(id,{id,days:new Set(),years:new Set(),night:0,count:0});
      const r=staticCells.get(id);
      r.days.add(day);r.years.add(y);r.count+=n;
      if(code%10>=5)r.night+=n;
    }
    if(!accepts(code,source))continue;
    for(const p of profiles){
      if(p.area>=0 && area!==p.area)continue;
      const key=d.slice(5);
      p.daily.set(key,(p.daily.get(key)||0)+n);
      p.annual[i][+key.slice(0,2)-1]+=n;
    }
    if(!cells.has(id))cells.set(id,Array(years.length).fill(0));
    cells.get(id)[i]+=n;
  }
  for(const p of profiles){
    p.monthly=Array.from({length:12},(_,m)=>p.annual.reduce((s,v)=>s+v[m],0)/years.length);
    p.series=days.map(key=>{
      const support=key==='02-29'?years.filter(y=>y%4===0).length:years.length;
      const count=p.daily.get(key)||0;
      return {key,count,support,mean:support?count/support:null};
    });
  }
  const sources=[...staticCells.values()].map(r=>({...r,days:r.days.size,years:r.years.size}))
    .sort((a,b)=>b.days-a.days||a.id-b.id);
  const trends=years.length<10?[]:adjust([...cells].map(([id,counts])=>({id,counts,...trend(years,counts)})));
  return {years,profiles,sources,trends};
}
