# Audit GIS și cartografic

Limitele sunt atribuite în pagina originală geo-spatial.org. Versiunea, licența fișierului inițial, data de referință, generalizarea și concordanța cu registrul SIRUTA actual nu au fost furnizate. Coordonate GeoJSON longitudine, latitudine în grade compatibile cu WGS84. Pentru Leaflet punctele se transmit latitudine, longitudine. Extinderea UAT este 20,262–29,7153 E, 43,6195–48,2652 N.

| Nivel | MultiPolygon | Cu mai multe părți | Suprafață însumată km² | Perechi cu suprapunere | Intersecții însumate km² |
|---|---:|---:|---:|---:|---:|
| Județe și București | 42 | 0 | 238.413,742 | 99 | 53,34325 |
| UAT | 3.186 | 40 | 238.373,478 | 7.450 | 360,08516 |

tests/gis.py proiectează în ETRS89-LAEA Europe, EPSG:3035 cu ordinea x,y. Sumele ariilor și intersecțiile pereche pot dubla suprafețe. Nu sunt estimări ale suprafeței oficiale sau arse. Fără normalizare în aplicație. Trei autointersecții UAT la 33621 Maieru, 39220 Știubieni și 141535 Horoatu Crasnei au fost reparate prin make_valid și păstrarea componentelor poligonale. Variația absolută de arie plană în coordonatele inițiale a fost sub 2×10⁻⁸ grade pătrate per obiect. Toate geometriile rezultate sunt valide individual. Suprapunerile între entități nu se pot rectifica autorizat fără limite de referință.

Cheile sunt unice. Niciun rând statistic fără geometrie, 29 UAT fără statistică și zero diferențe de nume pentru cele 3.157 cu rând. Codurile județelor coincid intern. La 46.065 rânduri anuale lipsea UAT_CC, recuperat prin SIRUTA. Cele 20 de vârfuri FRP se află în județul indicat după testul UAT. În cele 19 puncte recente, 17 au corespondent, două sunt marcate neatribuite și păstrate în fișier. Din cele 23.194 de puncte recuperate istoric, 20.338 corespund, 2.813 sunt exterioare, 29 ambigue, 11 cu nume diferit și 3 cu județ diferit. Rezultatul depinde de geometria generalizată. Nu demonstrează trecerea frontierei legale. Vechiul prag 0,11° nu reprezenta o distanță metrică constantă. Noul index STRtree acceptă un punct numai dacă intersectează o singură geometrie și se află strict în interior.

## Reprezentare

- Cumulul și anii au aceleași centre la pas de 0,1° în date. Dimensiunea grafică de 0,2° pe an dubla latura. Centrele grilei nu sunt poziții de detecție. Suprafața fizică a celulelor diferă cu latitudinea.
- Grila și coropletele codifică rădăcina raportului valoare/maxim. La jumătatea legendei se află maximul împărțit la patru. Simbolurile au raza 13√(v/max) px cu minim vizibil 1 px. Culorile sunt relative fiecărei selecții. Pentru comparația între ani se citesc valorile numerice. Numărul brut depinde de întinderea unității și de acoperirea senzorilor.
- Heatmap-ul aplică aceeași pondere centrelor, rază 18 px, blur 20 px, maxZoom 8. Suprapunerea, zoomul și opacitatea fac intensitatea relativă. Parametrii sunt vizuali, fără calibrare de densitate. Harta și PNG-ul au aceeași legendă. Gri sau gol indică lipsa rândului. Simbolurile recente codifică FRP în MW cu praguri 2, 5, 15, 50, rază limitată.
- Titlurile hărții, clasamentele, ferestrele detaliate și URL-ul folosesc selecția hărții. Valorile anuale absente nu sunt preluate din totaluri. Comparați images/before-export.png și images/export-heat.png. Fundalul județean funcționează local, fără dale CARTO.
