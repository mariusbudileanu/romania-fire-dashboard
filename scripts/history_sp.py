"""One-off recovery. Only FIRMS data columns may leave the job."""
import csv, io, os, time, urllib.request
from datetime import date, timedelta
from pathlib import Path

dest = Path('recovery')
dest.mkdir(exist_ok=True)
key = os.environ['FIRMS_API_KEY']
end = date(2026,12,22)
bbox = '20.0,43.5,30.0,48.5'
fields = 'latitude longitude brightness bright_ti4 scan track acq_date acq_time satellite instrument confidence version bright_t31 bright_ti5 frp daynight type'.split()

def get(product, start, n):
    url = f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/{product}/{bbox}/{n}/{start}'
    try:
        with urllib.request.urlopen(url,timeout=45) as f:
            data = f.read().decode('utf-8-sig')
        rows = csv.DictReader(io.StringIO(data))
        if key in data or not set('latitude longitude acq_date acq_time satellite frp'.split()) <= set(rows.fieldnames or []):
            reason = next((token for token in ['Invalid','invalid','limit','days','date','available','MAP_KEY','Error','Forbidden','No data','DOCTYPE'] if token in data),'unknown')
            print(f'::warning::{product} {start} response {reason} size {len(data)}')
            return None
        values = list(rows)
        if any(not start <= date.fromisoformat(r['acq_date']) < start+timedelta(days=n) for r in values):
            return None
        return values
    except Exception as e:
        print(f'::warning::{product} {start} {type(e).__name__} {getattr(e, "code", 0)}')
        return None

from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from time import monotonic
lock=Lock()
last=0
def collect(task):
    global last
    product,start,n=task
    for wait in (0,10,90,600):
        time.sleep(wait)
        with lock:
            time.sleep(max(0,last+.32-monotonic()))
            last=monotonic()
        rows=get(product,start,n)
        if rows is not None:
            with (dest/f'{product}_{start}.csv').open('w',newline='') as f:
                writer=csv.DictWriter(f,fields,extrasaction='ignore')
                writer.writeheader()
                writer.writerows(rows)
            return len(rows)
    raise RuntimeError(f'{product} {start}')
for lo,hi in [(2023,2025),(2000,2022)]:
    tasks=[]
    for sensor,first in [('MODIS',date(2000,11,1)),('VIIRS_SNPP',date(2012,1,1)),('VIIRS_NOAA20',date(2018,4,1)),('VIIRS_NOAA21',date(2023,3,1))]:
        start=max(date(lo,1,1),first)
        while start.year<=hi:
            n=min(5,(date(start.year+1,1,1)-start).days)
            tasks.append((sensor+'_SP',start,n))
            start+=timedelta(days=n)
    tasks.sort(key=lambda t:t[1],reverse=True)
    total=0
    with ThreadPoolExecutor(4) as pool:
        for i,k in enumerate(pool.map(collect,tasks),1):
            total+=k
            if i%50==0 or i==len(tasks):
                print(lo,i,len(tasks),total,flush=True)
