"""Check tracked publication files before release or from the staged index."""
import re
import subprocess
import sys
import unicodedata
from pathlib import Path

def git(*args):
    return subprocess.check_output(['git', *args])

def check(ref):
    names=git('ls-tree','-r','--name-only','-z',ref).decode().split('\0')
    patterns=[
        r'(?:drive|docs)\.google\.com/',
        r'\b(?:a|au) (?:furnizat|pregătit|trimis|încărcat|pus la dispoziție)\b.{0,70}(?:geometri|fișier|stratur|poligo|datele|limitel)',
        r'(?:geometri|fișier|limit|datele|stratur)\w*.{0,55}(?:autorului|furnizate de|primite de la|noastre|private)',
        r'\b(?:handover|aipp|todo|fixme|rollback|backup)\b|\brad-\d{3}',
        r'\b(?:gpkg|geopackage|stereo 70)\b|\bEPSG:3844\b',
    ]
    failed=[]
    for name in filter(None,names):
        p=Path(name)
        if p.suffix.lower() in {'.gpkg','.7z','.zip','.docx','.xlsx'} or re.search(
            r'(^|/)(audit|handover|project_state|decisions|agents|aipp)([./_-]|$)',name,re.I):
            failed.append(name)
        if p.suffix not in {'.html','.md','.js','.mjs','.txt'} or name.startswith(('vendor/','tests/','scripts/')):
            continue
        data=unicodedata.normalize('NFC',git('show',ref+':'+name).decode())
        for pattern in patterns:
            if re.search(pattern,data,re.I):
                failed.append(name)
                break
    if failed:
        raise SystemExit('Review publication files: '+', '.join(sorted(set(failed))))
    print('Publication checks passed')

if __name__=='__main__':
    check(git('write-tree').decode().strip() if '--staged' in sys.argv else 'HEAD')
