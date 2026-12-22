// Build only. Requires topojson-server@3.0.1 and topojson-client@3.1.0.
const fs = require('node:fs');
const assert = require('node:assert/strict');
const units = JSON.parse(fs.readFileSync('uat.geojson'));
const t = require('topojson-server').topology({units});
t.transform = {scale:[1e-6,1e-6],translate:[0,0]};
for(const arc of t.arcs){
  let x=0,y=0;
  for(const [i,point] of arc.entries()){
    const a=Math.round(point[0]*1e6), b=Math.round(point[1]*1e6);
    arc[i]=[a-x,b-y];
    x=a;
    y=b;
  }
}
const decoded = require('topojson-client').feature(t,t.objects.units);
function normalize(obj){
  return JSON.parse(JSON.stringify(obj,(k,v)=>typeof v==='number'?+v.toFixed(6):v));
}
decoded.features.forEach((f,i)=>{assert.deepEqual(f.properties,units.features[i].properties);assert.equal(f.id,units.features[i].id);});
fs.writeFileSync(process.argv[2],JSON.stringify(normalize(decoded)));
fs.writeFileSync('uat.topo.json',JSON.stringify(t));
