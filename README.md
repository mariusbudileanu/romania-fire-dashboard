# FireAtlas România

[![Atlas interactiv](https://img.shields.io/badge/Deschide-atlasul-cc450e)](https://mariusbudileanu.github.io/romania-fire-dashboard/) [![Licență MIT](https://img.shields.io/badge/Licen%C8%9B%C4%83-MIT-0f6b8c)](LICENSE) [![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25533771.svg)](https://doi.org/10.5281/zenodo.25533771)

[Deschide harta](https://mariusbudileanu.github.io/romania-fire-dashboard/) · [Analize](https://mariusbudileanu.github.io/romania-fire-dashboard/?tab=charts) · [Calendar și grilă de 5 km](https://mariusbudileanu.github.io/romania-fire-dashboard/calendar.html) · [Detecții recente](https://mariusbudileanu.github.io/romania-fire-dashboard/?tab=live) · [Metodologie și surse](METHODOLOGY.md)

**FireAtlas România** este un atlas interactiv al anomaliilor termice observate din satelit în România începând din anul 2000. Reunește detecțiile senzorilor **MODIS și VIIRS** din [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) și permite explorarea lor la nivel național, pe județe și pentru cele 3.186 de unități administrativ-teritoriale (UAT).

În ce luni apar cele mai multe detecții într-un județ? Cum se schimbă distribuția lor de la un an la altul? Puteți compara două hărți la aceeași scară de valori, urmări evoluția lunară și exporta tabelele pentru propriile analize. La compararea anilor, țineți cont de schimbările de senzori și de acoperire.

*FireAtlas Romania is an interactive atlas of satellite thermal anomalies recorded in Romania since 2000. Explore NASA FIRMS observations from MODIS and VIIRS, compare annual maps, examine seasonal patterns and export local statistics. A detection does not necessarily correspond to a separate fire.*

**Cum se interpretează o detecție.** Aceeași sursă poate apărea în mai mulți pixeli sau la trecerile succesive ale sateliților. Printre surse se pot afla și instalații industriale. Din aceste date nu se pot deduce numărul incendiilor distincte, suprafața arsă sau durata lor. Atlasul nu oferă avertizări de urgență.

## Seria de observații · v2.8.0

Harta, graficele și exporturile folosesc aceeași serie de detecții. Observațiile standard NOAA-21 sunt disponibile din martie 2023. Pentru lunile recente, datele preliminare sunt înlocuite cu cele standard pe măsură ce NASA le publică și se verifică acoperirea. Consultați [metodologia](METHODOLOGY.md) înainte de a compara ani cu senzori diferiți.

## Cum se explorează datele

1. În **Hartă**, căutați un județ sau o unitate administrativ-teritorială (UAT). Pentru o localitate cu nume comun, verificați județul și codul SIRUTA. Selectați un an din cronologie ori alegeți un interval. Tasta `/` focalizează căutarea. Cu `Shift` și clic puteți selecta mai multe unități de același nivel.
2. Pentru a compara ani, folosiți **Compară**. Cele două hărți au aceeași scară de valori. Verificați ce produse satelitare au contribuit în fiecare an înainte de a interpreta diferențele.
3. În **Analize**, urmăriți seria teritoriului ales sau selectați un filtru național. Un tabel sub fiecare grafic permite citirea și exportul valorilor. Seria lunară națională păstrează golurile din arhivă.
4. În **Calendar**, selectați o zi pentru a cartografia detecțiile sau o celulă de 5 × 5 km pentru a-i examina calendarul. Puteți compara frecvența observațiilor, zilele distincte, anii cu detecții și seria maximă de zile consecutive. Descărcați datele zilnice în CSV și grila în CSV sau GeoJSON.
5. În [Surse, sezonalitate și tendințe](https://mariusbudileanu.github.io/romania-fire-dashboard/calendar.html?view=research), localizați celule cu surse termice statice, comparați profilurile sezoniere ale județelor și examinați tendințele pe grila de 5 km pentru un singur satelit. Rezultatele se pot descărca în CSV.
6. În [Evenimente](https://mariusbudileanu.github.io/romania-fire-dashboard/events.html), explorați grupurile experimentale din 2000–2025. Alegeți un grup pentru redarea observațiilor, contur, elipsă, graficul FRP și comparația a nouă combinații de praguri. [Exemplu din Tulcea](https://mariusbudileanu.github.io/romania-fire-dashboard/events.html?event=FA2025-375896).
7. În [Terenuri](https://mariusbudileanu.github.io/romania-fire-dashboard/land.html), analizați distribuția detecțiilor din 2018 pe cele 37 de clase CORINE prezente în România. Filtrați după județ, platformă, grupă sau clasă și descărcați selecția în CSV.
8. În **Detecții recente**, verificați ora UTC a generării și fereastra afișată. Punctele provin dintr-un fișier actualizat periodic. Nu există un flux continuu în browser.

Pentru a cita o analiză, păstrați legătura selecției, data actualizării, revizia Git a datelor și exportul. Linkul redeschide filtrele pe datele disponibile la momentul accesării. O actualizare poate modifica rezultatele aceleiași interogări.

## Surse și citare

Versiunea arhivată a programului are următoarea referință. Pentru analizele din atlasul online indicați separat versiunea 2.8.0, data accesării și revizia datelor.

Budileanu, M. (2026). *FireAtlas România* (v2.1.1) [Software]. Zenodo. [10.5281/zenodo.25533771](https://doi.org/10.5281/zenodo.25533771)

[Toate versiunile proiectului pe Zenodo](https://doi.org/10.5281/zenodo.25533770)

Datele provin din [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/). [Metodologia](METHODOLOGY.md) descrie indicatorii, acoperirea temporală, limitele interpretării și sursele cartografice.

[Arhiva de observații NASA FIRMS](FIRMS_ARCHIVE.md)

## Rulare locală

Cu Python 3 instalat, porniți serverul din directorul proiectului.

```sh
python -m http.server 8765 --bind 127.0.0.1
```

Deschideți [atlasul local](http://127.0.0.1:8765/) într-un browser cu JavaScript activ. Vizualizarea folosește resurse locale și nu necesită o cheie NASA.

## Licență și atribuiri

Codul original FireAtlas România este disponibil sub [licența MIT](LICENSE).

Datele NASA FIRMS, limitele administrative și fundalurile cartografice își păstrează condițiile de utilizare și atribuire. Consultați [sursele cartografice și metodologia](METHODOLOGY.md) și [licențele bibliotecilor, fonturilor și pictogramelor](vendor/).
