import assert from 'node:assert/strict';
import {ordinal,iso,summarize} from '../persistence.mjs';
const a=ordinal('2024-02-28'), b=ordinal('2024-12-31');
assert.equal(iso(a+1),'2024-02-29');
const rows=[[2*a,1,0,3],[2*a+1,1,1,2],[2*a+2,1,5,4],[2*a+4,1,0,1],[2*b+1,1,0,1],[2*b+2,2,0,3]];
const filters={first:a,last:b+1,county:-1,product:-1};
const run=v=>summarize(rows,{...filters,...v});
assert.equal(run().total,14);
assert.equal(run().grid.get(1).streak,3);
assert.equal(run().grid.get(1).days,4);
assert.equal(run().grid.get(1).years,1);
assert.equal(run({local:true}).grid.get(1).years,2);
assert.equal(run({local:true}).calendar.get(a+1),6);
assert.equal(run({local:true,last:b}).total,10);
assert.equal(run({day:a}).total,5);
assert.equal(run({cell:2}).calendar.size,1);
assert.equal(run({county:0}).grid.get(1).streak,1);
assert.equal(run({product:1}).total,6);
assert.equal(run({first:b+2}).grid.size,0);
assert.equal(run().grid.get(1).start,a);
assert.equal(run().grid.get(1).end,a+2);

import {trend,adjust,accepts,analyze} from '../research.mjs';
assert.equal(accepts(28,'exclude'),false);
assert.equal(accepts(20,'exclude'),true);
assert.equal(accepts(23,'2','D'),true);
assert.equal(accepts(28,'2','D'),false);
assert.deepEqual(trend([2001,2004,2005],[4,4,4]),{slope:0,s:0,p:1});
assert.equal(trend([2001,2004,2005],[9,3,1]).slope,-2);
assert.deepEqual(adjust([{p:.9},{p:.01},{p:.015}]).map(v=>v.q),[.0225,.0225,.9]);
const sample=[];
for(let y=2013;y<=2026;y++){
  for(let m=1;m<=12;m++){
    if(y===2015&&m===5)continue;
    const t=ordinal(y+'-'+String(m).padStart(2,'0')+'-01')*2;
    sample.push([t,100,1,1,21],[t,100,5,3,28],[t,100,5,9,31]);
  }
}
const study=analyze(sample,2,'exclude',0,1);
assert.equal(study.years.length,12);
assert.equal(study.sources.length,0);
assert.equal(study.profiles[0].series[59].support,3);
assert.equal(study.profiles[1].monthly[0],0);
assert.equal(study.trends[0].q,1);
assert.equal(study.trends[0].counts[0],12);
