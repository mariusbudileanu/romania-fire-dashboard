"""Rebuild a national research CSV and optionally refresh verified locations."""
import argparse
import gzip
import hashlib
import csv
import research_gis as gis
import json
from pathlib import Path
from firms_store import Archive

def refresh(storage, baseline, gpkg, dest, locations=False):
    root=Path(__file__).resolve().parents[1]
    expected=json.loads((root/'scripts/source_areas.json').read_text())['source_sha256'][0]
    if gis.sha(gpkg)!=expected:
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
    assigned=[]
    codes={}
    for r in gis.classify(rows,tree,cols):
        key=f'{float(r[2])},{float(r[3])}'
        if codes.setdefault(key,str(r[12]))!=str(r[12]):
            raise ValueError('Ambiguous assignment')
        if r[11]=='assigned':
            assigned.append(r+[r[9].split('/')[0],gis.products[r[1]]])
    source=baseline if baseline.is_file() else baseline/'FIRMS/observations.csv'
    with (gzip.open(source,'rt') if source.suffix=='.gz' else source.open()) as f:
        reader=csv.reader(f)
        header=next(reader)
        past=[r for r in reader if r[0][:4]<'2026']
    if header==gis.fields+['stream','product','brightness']:
        header=header[:-1]
        past=[r[:-1] for r in past]
    reference=json.loads(gzip.decompress((root/'data/standard.json.gz').read_bytes()))[0]
    fingerprint=hashlib.sha256()
    for row in past:
        fingerprint.update(('\t'.join(row)+'\n').encode())
    if (fingerprint.hexdigest()!=reference['history_sha256'] or len(past)!=reference['kpis']['total']
            or header!=gis.fields+['stream','product']):
        raise ValueError('Unexpected baseline')
    with dest.open('x',newline='') as f:
        w=csv.writer(f)
        w.writerow(header)
        w.writerows(past)
        w.writerows(assigned)
    if locations:
        from publish_archive import packed
        packed(root/'data/locations.json.gz',dict(sorted(codes.items())))
    print(len(past),len(assigned),len(past)+len(assigned))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    for arg in ['storage','baseline','gpkg','dest']:
        parser.add_argument(arg,type=Path)
    parser.add_argument('--locations',action='store_true')
    opt=parser.parse_args()
    refresh(opt.storage,opt.baseline,opt.gpkg,opt.dest,opt.locations)
