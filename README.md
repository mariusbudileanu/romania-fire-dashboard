# FireAtlas România

[Deschide harta](https://mariusbudileanu.github.io/romania-fire-dashboard/) · [Analize](https://mariusbudileanu.github.io/romania-fire-dashboard/?tab=charts) · [Detecții recente](https://mariusbudileanu.github.io/romania-fire-dashboard/?tab=live) · [Metodologie și surse](METHODOLOGY.md)

FireAtlas permite explorarea înregistrărilor de anomalii termice NASA FIRMS atribuite României. Aceeași sursă poate apărea în mai mulți pixeli sau la trecerile succesive ale sateliților. Printre surse se pot afla și instalații industriale. Din aceste date nu se pot deduce numărul incendiilor distincte, suprafața arsă sau durata lor. Atlasul nu oferă avertizări de urgență.

## Cum se explorează datele

1. În **Hartă**, căutați un județ sau o unitate administrativ-teritorială (UAT). Pentru o localitate cu nume comun, verificați județul și codul SIRUTA. Selectați un an din cronologie ori alegeți un interval. Tasta `/` focalizează căutarea. Cu `Shift` și clic puteți selecta mai multe unități de același nivel.
2. Pentru a compara ani, folosiți **Compară**. Cele două hărți au aceeași scară de valori. Verificați ce produse satelitare au contribuit în fiecare an înainte de a interpreta diferențele.
3. În **Analize**, urmăriți seria teritoriului ales sau selectați un filtru național. Un tabel sub fiecare grafic permite citirea și exportul valorilor. Seria lunară națională păstrează golurile din arhivă.
4. În **Detecții recente**, verificați ora UTC a generării și fereastra afișată. Punctele provin dintr-un fișier actualizat periodic. Nu există un flux continuu în browser.

Pentru a cita o analiză, păstrați legătura selecției, data actualizării, revizia Git a datelor și exportul. Linkul redeschide filtrele pe datele disponibile la momentul accesării. O actualizare poate modifica rezultatele aceleiași interogări.

## Surse și citare

Datele provin din [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/). [Metodologia](METHODOLOGY.md) descrie indicatorii, acoperirea temporală, limitele interpretării și sursele cartografice.

[Arhiva de observații NASA FIRMS](FIRMS_ARCHIVE.md)

## Rulare locală

Cu Python 3 instalat, porniți serverul din directorul proiectului.

```sh
python -m http.server 8765 --bind 127.0.0.1
```

Deschideți [atlasul local](http://127.0.0.1:8765/) într-un browser cu JavaScript activ. Vizualizarea folosește resurse locale și nu necesită o cheie NASA.

[Licențele bibliotecilor, fonturilor și pictogramelor](vendor/)
