# FireAtlas România

[Deschide harta](https://mariusbudileanu.github.io/romania-fire-dashboard/) · [Analize](https://mariusbudileanu.github.io/romania-fire-dashboard/?tab=charts) · [Detecții recente](https://mariusbudileanu.github.io/romania-fire-dashboard/?tab=live) · [Metodologie și surse](METHODOLOGY.md)

FireAtlas permite explorarea înregistrărilor de anomalii termice NASA FIRMS atribuite României. Aceeași sursă poate apărea în mai mulți pixeli sau la trecerile succesive ale sateliților. Printre surse se pot afla și instalații industriale. Din aceste date nu se pot deduce numărul incendiilor distincte, suprafața arsă sau durata lor. Atlasul nu oferă avertizări de urgență.

## Cum se explorează datele

1. În **Hartă**, căutați un județ sau o unitate administrativ-teritorială (UAT). Pentru o localitate cu nume comun, verificați județul și codul SIRUTA. Selectați un an din cronologie ori alegeți un interval. Tasta `/` focalizează căutarea. Cu `Shift` și clic puteți selecta mai multe unități de același nivel.
2. Pentru a compara ani, folosiți **Compară**. Cele două hărți au aceeași scară de valori. Verificați ce produse satelitare au contribuit în fiecare an înainte de a interpreta diferențele.
3. În **Analize**, urmăriți seria teritoriului ales sau selectați un filtru național. Un tabel sub fiecare grafic permite citirea și exportul valorilor. Seria lunară națională păstrează golurile din arhivă.
4. În **Detecții recente**, verificați ora UTC a generării și fereastra afișată. Punctele provin dintr-un fișier actualizat periodic. Nu există un flux continuu în browser.

Pentru a cita o analiză, păstrați legătura selecției, data actualizării, revizia Git a datelor și exportul. Linkul redeschide filtrele pe datele disponibile la momentul accesării. O actualizare poate modifica rezultatele aceleiași interogări.

## Rulare locală

Din rădăcina proiectului, cu Python 3, executați

```sh
python -m http.server 8765 --bind 127.0.0.1
```

Deschideți [127.0.0.1:8765](http://127.0.0.1:8765/) într-un browser cu JavaScript activ. Aplicația citește date, biblioteci, fonturi și fundalul cartografic de pe același server. Vizualizarea nu necesită cheie NASA. Deschiderea directă a fișierului HTML de pe disc poate bloca modulele și încărcarea datelor.

## Verificări reproductibile

Cu serverul pornit, folosiți un al doilea terminal din aceeași revizie a proiectului. Comenzile de mai jos presupun un mediu virtual cu Python 3.12 și Node.js 24. Chromium poate fi instalat prin Playwright dacă nu este deja în `PATH`.

```sh
python -m pip install "shapely>=2,<3" pyproj numpy playwright pillow
python -m playwright install chromium
node --check dashboard.js
node tests/engine.mjs
python scripts/validate.py
python scripts/areas.py --check
python -m unittest discover tests
python tests/gis.py
python tests/compare_stats.py
python tests/browser.py
```

Testele verifică relațiile dintre agregate, importul cu răspunsuri simulate, geometriile, calculul ariilor, clasificările și comportamentul în browser. Comparația statistică recalculează indicatorii în Python folosind aceleași fișiere agregate. Rezultatele locale se scriu în `test-results/`. Pentru diagnosticul istoric, `python tests/history.py` cere istoricul Git complet între `acb8562` și `714d58b`.

Pentru verificarea site-ului public folosiți `python tests/pages.py` și rulați testele de browser cu `BASE_URL` setat la adresa site-ului, inclusiv bara finală. Comparați aceeași revizie a codului și a datelor pe server și în copia de lucru.

## Structură și întreținere

| Componentă | Rol |
|---|---|
| `index.html`, `atlas.css`, `stats.css`, `dashboard.js` | Interfață, navigare, filtre și selecție |
| `analysis.mjs`, `map.mjs`, `stats.mjs`, `exports.mjs` | Agregare, clasificări, straturi, grafice, tabele și exporturi |
| `fires_data` și `judete_timeseries` | Perechi JSON și JavaScript cu agregate naționale, teritoriale și pe grilă |
| `geography.js`, `judete_exact.geojson` | Județe, municipiul București și, în script, seria istorică de sezonalitate |
| `uat.topo.json`, `uat_stats.json` | Geometrii și agregate încărcate la cerere, legate prin SIRUTA |
| `areas.json`, `basemap/` | Arii aproximative și fundal local |
| `recent_fires.js` | Fereastra de observații recente cu momentul generării în UTC |

[Fluxul de actualizare](.github/workflows/update_firms.yml) este programat zilnic la 04, 10, 16 și 22 UTC pe `main`. Doar importul folosește secretul GitHub Actions `FIRMS_API_KEY`. La o eroare, verificați ultima rulare și ultima fereastră validă. Dacă ferestrele nu se mai suprapun, recuperați și validați separat perioada lipsă înainte de reluare. Păstrați registrul de chei și verificați împreună cele șase fișiere dinamice. Evitați să suprascrieți o actualizare publicată între timp.

`scripts/reconcile.py` conține o migrare unică pentru schema istorică din `714d58b`. Nu executați migrarea asupra datelor curente. Funcțiile de agregare și salvare din același modul sunt folosite la importurile periodice.

După o modificare justificată a limitelor, verificați corespondența codurilor, geometriile și seriile afectate înainte de regenerarea `areas.json` cu `python scripts/areas.py`. [Metodologia](METHODOLOGY.md) descrie și reproducerea fundalului.

Bibliotecile Leaflet 1.9.4, Leaflet.heat 0.2.0 și Chart.js 4.4.0, fontul Inter și pictogramele Lucide sunt însoțite de [licențele componentelor](vendor/). Atribuirile datelor și limitele de utilizare se găsesc în [metodologie](METHODOLOGY.md).

Pentru GitHub Pages, lista de publicare din `_config.yml` include fișierele aplicației și directoarele dedicate `basemap/` și `vendor/`. Păstrați în aceste directoare exclusiv resurse publice și licențele lor. Sincronizați lista cu `RUNTIME` din `tests/pages.py` și verificați cu istoricul complet, inclusiv eticheta `scientific-v1.0.0`.

## Verificări și procesare offline

Aplicația rămâne statică. Instrumentele de mai jos rulează separat, din rădăcina proiectului, cu Python 3.11+, Shapely 2.1+ și pyproj. Folosiți directoare de ieșire private în afara site-ului.

- `python scripts/topology.py` calculează în EPSG:3035 suprafața unică suprapusă în fiecare strat și diferențele de acoperire. Pentru GeoPackage instalați și pyogrio. Exemplu de comandă `python scripts/topology.py --gpkg limite.gpkg --uat uat --county judete --uat-id siruta --county-id code`. Verificați proiecția declarată în sursă.
- `python scripts/archive.py ../rezultat produs1.csv produs2.csv` procesează exporturi cu antet FIRMS în majuscule, inclusiv ACQ_DATE, ACQ_TIME, LATITUDE, LONGITUDE, SATELLITE și FRP. Lista datelor acceptă formatul AAAA/LL/ZZ sau AAAA-LL-ZZ. Păstrați originalele. Consultați manifestul și abaterile pe produs înainte de utilizare. Grila de 5 km reține colțurile SV în metri, numărul anilor cu observații și percentilele pe platformă. Se folosește prima variantă a unei chei pentru analiza exploratorie.
- `python scripts/recent_history.py ../istoric.csv.gz` extrage versiunile de observații dintr-o clonă completă. Nu însumați aceste rânduri cu observațiile istorice.
- `FIRMS_RETIRED` acceptă la execuție identificatorii produselor retrase, separați prin spații, după confirmarea oficială. Implicit se interoghează toate. MODIS include Terra și Aqua. O platformă inactivă nu justifică oprirea întregului produs.
- Din „Despre date și metodologie” deschideți modulul experimental Sentinel-3. Cu serverul local pornit, `python tests/sentinel.py` verifică importul și exportul pe date sintetice.

### Reproducerea limitelor administrative

Folosiți o copie separată a proiectului. Sursele GeoPackage private rămân în afara depozitului. Înainte de publicare, comparați codurile SIRUTA, ariile și atribuirile punctelor. Comenzile de generare rescriu fișierele derivate.

```sh
python scripts/boundaries.py ../ro_uat_poligon.gpkg ../ro_judete_poligon.gpkg
python scripts/areas.py
npm install --prefix ../build --ignore-scripts topojson-server@3.0.1 topojson-client@3.1.0
NODE_PATH=../build/node_modules node scripts/pack-uat.cjs ../build/decoded.json
python tests/coverage.py ../build/decoded.json
python scripts/areas.py --check
python scripts/validate.py
```

Sunt necesare pyogrio, Shapely 2.1+ cu GEOS 3.12+ și pyproj. Browserul folosește copia locală topojson-client 3.1.0, cu licența din vendor. Pentru analiza offline în Stereo 70 adăugați opțiunea `--gpkg ../ro_uat_poligon.gpkg` la comanda scripts/archive.py. Fișierul uat.geojson rămâne pentru procesarea NRT și teste.

[Arhiva permanentă FIRMS și reconcilierea cu produsele standard](FIRMS_ARCHIVE.md)
