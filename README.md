# România Fire Watch

[Dashboard public](https://mariusbudileanu.github.io/romania-fire-dashboard/) · [Hartă termică](https://mariusbudileanu.github.io/romania-fire-dashboard/?layer=heat&metric=count&tmode=all) · [Metodologie](METHODOLOGY.md) · [Sinteză](audit/10_EXECUTIVE_SUMMARY.md)

Explorator static de înregistrări NASA FIRMS atribuite României. Arhiva include detecții termice repetate, surse industriale și atribuiri istorice incerte la frontieră. Nu folosiți valorile ca număr de incendii, suprafață arsă, avertizare operațională sau clasament al riscului.

## Pornire și verificări

Din rădăcină rulați `python -m http.server 8765 --bind 127.0.0.1`, apoi deschideți http://127.0.0.1:8765/. Aplicația folosește exclusiv resurse locale la afișare. Sunt necesare HTTP și JavaScript. Nu este necesară o cheie pentru vizualizare.

Pentru teste, folosiți Python 3.11 sau 3.12 într-un mediu virtual, Node pentru verificarea sintaxei și Chromium. Într-un al doilea terminal, cu serverul pornit, executați următoarele comenzi.

```sh
python -m pip install "shapely>=2,<3" pyproj playwright pillow
# Dacă nu există chromium în PATH
python -m playwright install chromium
node --check dashboard.js
python scripts/validate.py
python -m unittest discover tests
python tests/gis.py
python tests/compare_stats.py
python tests/browser.py
# Opțional, cu istoric Git complet până la 714d58b
python tests/history.py
```

Testele scriu în test-results. BASE_URL permite testarea unei versiuni servite din altă locație, cu bară finală. `python tests/pages.py` verifică amprentele fișierelor de producție la adresa publică. Comparați numai cu aceeași revizie de date. Nu regenerați peste matricea de referință când se schimbă datele.

## Structură

index.html conține structura și stilurile. dashboard.js coordonează graficele Chart.js, hărțile Leaflet, filtrele, URL-urile și exportul. geography.js include județele și seria istorică pe 36 de intervale. vendor conține Leaflet 1.9.4, Leaflet.heat 0.2.0, Chart.js 4.4.0 și html2canvas 1.4.1 cu licențele aferente. Fișierele fires_data și judete_timeseries au perechi JSON/JS. UAT-urile se încarcă la cerere. recent_fires.js conține fereastra NRT.

[Manifest](DATA_MANIFEST.md) · [Teste](audit/07_TEST_RESULTS.md) · [Actualizare și reluare](HANDOVER.md) · [Publicare și rollback](audit/08_DEPLOYMENT_AND_ROLLBACK.md) · [Decizii](DECISIONS.md)
