const epoch=Date.UTC(2000,0,1);
export const ordinal=iso=>(Date.parse(iso+'T00:00:00Z')-epoch)/86400000;
export const iso=day=>new Date(epoch+day*86400000).toISOString().slice(0,10);
export const cellId=id=>'E'+(Math.floor(id/1000)*5)+'N'+(id%1000*5);
export const corners=(nodes,id)=>[id,id+1000,id+1001,id+1,id].map(k=>nodes[k]);

export function summarize(rows,{first,last,local,county,product,day,cell}) {
  const grid=new Map(),calendar=new Map(),years=new Map();
  let total=0,days=0,prior=-1;
  // Day keys are sorted by UTC date and then by whether local midnight was crossed.
  for(const [key,id,tag,n] of rows){
    const t=(key>>1)+(local?(key&1):0);
    if(t<first||t>last||(county>=0&&(tag>>2)!==county)||(product>=0&&tag%4!==product))continue;
    if(cell==null||cell===id)calendar.set(t,(calendar.get(t)||0)+n);
    if(day!=null&&day!==t)continue;
    total+=n;
    if(t!==prior){days++;prior=t}
    let r=grid.get(id);
    if(!r){
      r={id,count:0,days:0,years:0,streak:0,run:0,first:t,last:null};
      grid.set(id,r);
    }
    r.count+=n;
    if(r.last===t)continue;
    if(!years.has(t))years.set(t,iso(t).slice(0,4));
    if(years.get(t)!==years.get(r.last))r.years++;
    r.days++;
    r.run=r.last!==null&&t===r.last+1?r.run+1:1;
    if(r.run>r.streak){
      r.streak=r.run;
      r.start=t-r.run+1;
      r.end=t;
    }
    r.last=t;
  }
  return {grid,calendar,total,days};
}
