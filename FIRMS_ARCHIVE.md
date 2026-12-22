# Arhivarea surselor NASA FIRMS

Ramura [firms-observations](https://github.com/mariusbudileanu/romania-fire-dashboard/tree/firms-observations) conține datele sursă din 2026 începând cu 1 ianuarie. Cele patru produse acoperă dreptunghiul 20°–30° E, 43,5°–48,5° N. Totalurile brute includ puncte din exteriorul țării. Fișierele păstrează câmpurile definite în FIELDS. UTC indică achiziția. FRP este exprimat în MW.

Fluxul Archive FIRMS observations rulează la 04:32, 10:32, 16:32 și 22:32 UTC. Se poate lansa și manual. Funcționează independent de actualizarea dashboardului, cu propria cerere NASA și fereastră de cinci zile. Reia intervalul de la ultimul succes al fiecărui produs după întreruperi. O fereastră fără rezultate nu șterge date și nu dovedește acoperirea satelitară. Istoricul Git păstrează reviziile, iar index.json conține amprentele fișierelor și numărul de rânduri. Pentru a cita o extragere, păstrați identificatorul commitului de date.

## Alegerea fluxului

Pentru fiecare lună și produs se citește numai fișierul indicat prin active. În NRT cheia include ora UTC, platforma și coordonatele. Ultima revizie a cheii primează, iar dispariția dintr-o fereastră nu șterge rândul. Coordonate revizuite pot genera chei suplimentare. Datele sunt preliminare.

După închiderea lunii, max_date din serviciul data_availability trebuie să acopere ultima zi. Toate ferestrele SP ale lunii se descarcă și se validează. Două rezultate nenule cu aceeași amprentă în zile UTC diferite permit trecerea la SP. O lună integral goală necesită verificare manuală dacă ar trebui să înlocuiască NRT. Fișierele NRT se păstrează. Lunile SP deja selectate nu se rescriu automat la o eventuală reprocesare ulterioară NASA. Pragurile inițiale sunt septembrie 2026 inclusiv pentru VIIRS și octombrie 2026 inclusiv pentru MODIS, verificate în rularea 51129239225.

La eroare, verificați produsul, through, pending și starea NASA. Un produs indisponibil nu blochează persistarea celorlalte. O eroare de integritate blochează publicarea. Se poate relua aceeași rulare. În caz de regresie, dezactivați temporar workflow-ul din Actions și reveniți prin git revert la versiunea validă a datelor sau a codului. Nu rescrieți istoricul.

## Refacerea seriei naționale

Într-o clonă locală a codului, cu Python 3.12, shapely 2.1+ și GEOS 3.12+, pyproj, pyogrio și numpy, folosiți pachetul de cercetare din 22 decembrie 2026 extras în directorul baseline și GeoPackage-ul original Stereo 70 al autorului. Păstrați numele directorului FIRMS din pachet. Alegeți o destinație nouă.

    git fetch origin firms-observations
    git worktree add --detach ../observatii FETCH_HEAD
    python scripts/firms_store.py ../observatii --check
    python scripts/refresh_research.py ../observatii baseline ro_uat_poligon.gpkg rezultat.csv

Sunt păstrate cele 428.412 observații din 2000–2025. De la începutul anului 2026 se recalculează atribuirea strictă pe UAT și grila de 5 km din fișierele selectate de index. Referințele file și row pentru 2026+ indică fișierul lunar și linia cu antet pe primul rând. Exportul rămâne separat de totalurile publicate. Geometriile originale și fișierele personale de lucru sunt păstrate în afara GitHub.
