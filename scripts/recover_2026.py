"""One-off recovery. Only FIRMS data columns may leave the job."""
import csv, io, os, time, urllib.request
from datetime import date, timedelta
from pathlib import Path

dest = Path('recovery')
dest.mkdir(exist_ok=True)
key = os.environ['FIRMS_API_KEY']
end = date(2026,12,22)
bbox = '20,43.5,30,48.5'
fields = 'latitude longitude brightness bright_ti4 scan track acq_date acq_time satellite instrument confidence version bright_t31 bright_ti5 frp daynight type'.split()

def get(product, start, n):
    url = f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/{product}/{bbox}/{n}/{start}'
    try:
        with urllib.request.urlopen(url,timeout=45) as f:
            data = f.read().decode('utf-8-sig')
        rows = csv.DictReader(io.StringIO(data))
        if key in data or not set('latitude longitude acq_date acq_time satellite frp'.split()) <= set(rows.fieldnames or []):
            return None
        values = list(rows)
        if any(not start <= date.fromisoformat(r['acq_date']) < start+timedelta(days=n) for r in values):
            return None
        return values
    except Exception:
        return None

for kind in ['NRT','SP']:
    for sensor in ['VIIRS_SNPP','VIIRS_NOAA20','VIIRS_NOAA21','MODIS']:
        product = sensor+'_'+kind
        start = date(2026,1,1)
        failed = count = 0
        while start <= end and failed < 3:
            n = min(10,(end-start).days+1)
            rows = get(product,start,n)
            time.sleep(.35)
            if rows is None:
                failed += 1
                print(product,start,'unavailable',flush=True)
            else:
                failed = 0
                with (dest/f'{product}_{start}.csv').open('w',newline='') as f:
                    writer = csv.DictWriter(f,fields,extrasaction='ignore')
                    writer.writeheader()
                    writer.writerows(rows)
                count += len(rows)
            start += timedelta(days=n)
        print(product,count,flush=True)
