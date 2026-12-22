"""Recover published rolling snapshots separately from science products."""
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
import subprocess
import sys


def git(*args):
    return subprocess.check_output(['git',*args],text=True)


def extract(dest):
    seen=set()
    counts=Counter()
    keys=['date','time','lat','lon','src','sat','frp','dn','jud','uat','siruta','version','confidence']
    with gzip.open(dest,'xt',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(['commit','snapshot']+keys)
        for ref in git('log','--reverse','--format=%H','--diff-filter=AM','--','recent_fires.js').splitlines():
            recent=json.loads(git('show',ref+':recent_fires.js').split('=',1)[1].strip().rstrip(';'))
            for p in recent['points']:
                row=tuple(p.get(k) for k in keys)
                if row not in seen:
                    writer.writerow([ref,recent['generated'],*row])
                    seen.add(row)
                    counts[p['date'][:4]]+=1
    print('Distinct row versions, not unique detections',counts)


if __name__=='__main__':
    extract(Path(sys.argv[1]))
