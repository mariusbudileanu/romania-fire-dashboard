# Arhiva de observații NASA FIRMS

[Fișierele lunare](https://github.com/mariusbudileanu/romania-fire-dashboard/tree/firms-observations) cuprind observații din 1 ianuarie 2026 pentru MODIS, VIIRS Suomi NPP, NOAA-20 și NOAA-21. Coordonatele sunt în WGS84, ora este UTC, iar puterea radiativă (FRP) se exprimă în megawați.

**Arhiva include și puncte din afara României.** Zona de extragere este cuprinsă între 20° și 30° E și între 43,5° și 48,5° N. Pentru analize teritoriale, filtrați punctele în funcție de limitele zonei studiate. Numărul brut de rânduri poate diferi de totalurile din atlas.

## Alegerea fișierului

Pentru fiecare produs și lună, consultați câmpul `active` din [index](https://github.com/mariusbudileanu/romania-fire-dashboard/blob/firms-observations/index.json). Folosiți o singură versiune a observațiilor.

- **NRT** cuprinde date preliminare, care pot fi revizuite.
- **SP** cuprinde datele standard reprocesate de NASA. Când seria standard a unei luni este disponibilă și verificată, aceasta devine seria de referință.
- **pending** indică o lună aflată în verificare. Până la confirmare, seria de referință rămâne NRT.

Câmpul `through` indică ultima dată interogată cu succes. Ziua curentă poate fi incompletă. Un fișier fără observații nu dovedește absența incendiilor.

Pentru reproducerea unei analize, consemnați produsul, perioada, versiunea datelor, identificatorul Git al arhivei și criteriile de selecție. Sursa datelor este [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/).
