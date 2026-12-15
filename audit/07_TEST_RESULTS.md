# Rezultate la 458.518 înregistrări

Toate verificările de mai jos au fost executate local, cu server HTTP Python și Chromium headless. Instrucțiuni în README.

| Verificare | Acoperire și rezultat |
|---|---|
| node --check dashboard.js | Sintaxă validă |
| scripts/validate.py | Perechi JS/JSON, 47.002 rânduri UAT–an, totaluri pe arii și timp, chei unice, coordonate, FRP și date recente |
| tests/gis.py și history.py | Toate geometriile, 928 versiuni recente, suprapunerile și limitele din raportul GIS |
| unittest discover tests | 5 teste reușite. Patru observații simulate adăugate, apoi zero la repetare. Verifică și CSV gol sau trunchiat, date imposibile, an bisect, valori nefinite, întreruperi, eroare fără secret, limită și suprapunere |
| tests/compare_stats.py | 33.269 comparații în CSV. 378 intervale × 7 serii, 42 județe și 861 perechi, 3.157 UAT. 338 din 560 combinații de hartă cu metrica disponibilă. Valori minime, maxime, medii și rangurile primelor zece acolo unde există |
| tests/browser.py | Chromium la 1440 × 960 și 390 × 844. Șase instanțe Chart.js și matricea lunară, 7 descărcări de grafice, PNG hartă termică, județe și UAT. 5 straturi × 4 metrici × 4 perioade (toate, 2000, 2019, 2026). 50 redate și 30 corect inactive. Nicio eroare observată la rularea finală |
| Interacțiuni | Modal și Escape, reset, sursă, zi/noapte, județe, UAT, clasamente, popup, zoom și pan, schimbare rapidă, animația anilor, date UTC, interval peste limită, 29 februarie, azi/ieri, restaurare din URL și parametri invalizi |
| Performanță locală | O rulare finală a măsurat 0,607 s până la ready și aproximativ 108 MB heap JS după parcurgerea hărților. Alte rulări au atins aproximativ 345 MB înaintea colectării memoriei. Nu este o limită garantată sau măsură a memoriei totale |

În CSV, coloana „Valoare afișată” este valoarea furnizată de funcțiile de producție în Chromium înainte de formatarea locală. Nu reprezintă 33.269 citiri optice. Python calculează separat din JSON. Indexul lunii de vârf începe la 0, lunile individuale la 1. Perechea X+X denotă o singură selecție. Două câmpuri vide reprezintă NoData concordant. Pentru întregi și ordinea clasamentelor se cere egalitate. Pentru rapoarte se admit 10⁻⁸ și pentru reduceri pe straturi 10⁻⁷ în unitatea indicatorului, pentru diferențele de aritmetică binară. În interfață, limita este jumătatea ultimei zecimale (0,005 MW la două zecimale, 0,05 MW la una), plus o marjă de 10⁻⁶–10⁻⁵. Matricea a fost regenerată și comparată octet cu octet.

Limite de testare. Nu s-au verificat API-ul cu cheie reală în Cloud, completitudinea arhivei primare, toate permutările posibile ale gesturilor, toate popup-urile prin click individual, alte motoare de browser, dispozitive fizice, cititoare de ecran sau profilarea prelungită a memoriei. Nu există un mod de cumul progresiv. Verificările publice se consemnează separat la publicare.
