"""Rebuild a separate national CSV using the archived 2026-12-22 GIS methods."""
import argparse
import csv
import research_gis as gis
import json
from pathlib import Path
from firms_store import Archive

def refresh(storage, baseline, gpkg, dest):
    hashes=json.loads((baseline/'base/input_hashes.json').read_text())
    if gis.sha(gpkg)!=hashes['uat.gpkg']:
        raise ValueError('Different administrative boundaries')
    store=Archive(storage)
    rows=[]
    for p,s in store.state.items():
        for m,info in sorted(s['months'].items()):
            kind=info['active']
            if m<'2026-01' or kind!=('SP' if 'SP' in info else 'NRT'):
                raise ValueError('Unexpected month or source')
            data=store.read(p,m,kind)
            for i,k in enumerate(sorted(data),2):
                r=data[k]
                rows.append(gis.norm(r['acq_date'],r['acq_time'],r['satellite'],r['latitude'],
                    r['longitude'],r['frp'],r['daynight'],r['confidence'],r['version'],
                    r['type'],info[kind]['file'],i))
    rows.sort(key=lambda r:(r[0],r[1],float(r[2]),float(r[3])))
    tree,cols=gis.polygons(gpkg)
    assigned=[r+[r[9].split('/')[0],gis.products[r[1]]] for r in gis.classify(rows,tree,cols)
              if r[11]=='assigned']
    with (baseline/'FIRMS/observations.csv').open() as f:
        reader=csv.reader(f)
        header=next(reader)
        past=[r for r in reader if r[0][:4]<'2026']
    if len(past)!=428412 or header!=gis.fields+['stream','product']:
        raise ValueError('Unexpected baseline')
    with dest.open('x',newline='') as f:
        w=csv.writer(f)
        w.writerow(header)
        w.writerows(past)
        w.writerows(assigned)
    print(len(past),len(assigned),len(past)+len(assigned))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    for arg in ['storage','baseline','gpkg','dest']:
        parser.add_argument(arg,type=Path)
    opt=parser.parse_args()
    refresh(opt.storage,opt.baseline,opt.gpkg,opt.dest)
