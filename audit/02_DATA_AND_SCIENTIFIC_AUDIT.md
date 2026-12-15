# Proveniență și audit al datelor

## Date disponibile

Fișierele din 714d58b acoperă noiembrie 2000 – 15 decembrie 2026, 27 de ani calendaristici atinși, 306 luni cu rând din 324 posibile. În afara celor zece luni inițiale lipsesc decembrie 2001 și 2002, ianuarie 2003, februarie 2005, decembrie 2007 și 2009, ianuarie 2010 și 2011. Absența unui rând nu dovedește absența observațiilor. Ultima zi este parțială. Datele unei zile urmează UTC.

| Produs cerut prin API area/csv | Platforme | Rezoluție nominală | Prima valoare pozitivă | Total arhivat |
|---|---|---|---:|---:|
| MODIS_NRT | Terra și Aqua | 1 km | 2000 | 114.262 |
| VIIRS_SNPP_NRT | Suomi NPP | 375 m | 2012 | 209.953 |
| VIIRS_NOAA20_NRT | NOAA-20 | 375 m | 2018 | 109.411 |
| VIIRS_NOAA21_NRT | NOAA-21 | 375 m | 2024 | 24.892 |

Am consultat descrierile oficiale NASA GIBS/Worldview la revizia 82bf1403b383807e824252983a0c0d67c242f578. [MODIS combinat](https://github.com/nasa-gibs/worldview/blob/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/modis/combined/MODIS_Combined_Thermal_Anomalies_All.md) descrie MOD14/MYD14, produse NRT și standard 061, puncte la centre aproximative și rezoluție temporală zilnică. [Suomi NPP](https://github.com/nasa-gibs/worldview/blob/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/viirs/snpp/VIIRS_SNPP_Thermal_Anomalies_375m_All.md), [NOAA-20](https://github.com/nasa-gibs/worldview/blob/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/viirs/noaa20/VIIRS_NOAA20_Thermal_Anomalies_375m_All.md) și [NOAA-21](https://github.com/nasa-gibs/worldview/blob/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/viirs/noaa21/VIIRS_NOAA21_Thermal_Anomalies_375m_All.md) descriu detecțiile VIIRS, două treceri nominale zilnice și răspunsul diferit la surse mici. Exemplele de produse NRT citate au versiunea 002. Am consultat și listele de atribute MODIS și VIIRS din aceleași directoare. Metadatele NOAA-21 repetă o referință NOAA-20. Nu transferăm acel identificator observațiilor.

Accesul direct la [documentația FIRMS API](https://firms.modaps.eosdis.nasa.gov/api/area/) nu a fost acordat de configurația Cloud. Nu s-au verificat exporturile originale față de API. Descrierile NASA precizează caracteristicile produselor, fără să certifice versiunile folosite în acest repository. Statutul standard/NRT, regulile QA, filtrele de încredere, selecția după tip și procedura de construire a lotului istoric nu pot fi reconstituite complet. Câmpul numeric de încredere 60 introdus constant de vechiul importator și tipul implicit zero nu sunt dovezi de calitate. Nu le folosim pentru concluzii.

## Reconciliere

- Obiectul JT înglobat în HTML avea 431.009 înregistrări. Seria națională pe 36 de intervale se păstrează separat în geography.js. Celelalte tabele înglobate contradictorii rămân recuperabile din tagul de backup.
- La acb8562 existau 434.997 înregistrări și 435.000 chei inițiale. La 714d58b au rămas la 434.997 seriile județene anuale, totalurile județene, grila anuală, histogramele FRP și confidence, tipurile și sateliții. Ultimele patru sunt serii închise. Datele live nu susțin conversia MODIS la clase VIIRS. Efectivele fixe nu pot fi filtrate ca date curente.
- La 714d58b totalul național, anul × produs, lunile, zi/noapte, grila completă, județ × lună și UAT au 458.518. Doar anul 2026 diferă în seriile anuale incomplete, cu 5.225 în loc de 28.746. Am reconstruit numărul pe județe din UAT, pe grilă prin diferență. Nicio celulă reziduală negativă. Regenerarea se face cu scripts/reconcile.py pe copia inițială.
- Noaptea însumează 96.095 observații, 20,96% aproximativ, afișat 21,0%. Câmpul vechi din kpis era 19,9%. FRP maxim este 2.203,1 MW. Sumele FRP UAT și grilă sunt 5.132.003,1 și 5.131.999,0 MW. Diferența de 4,1 MW rămâne documentată, fără ajustarea sumelor. La 987 UAT și 1.057 celule media stocată se abătea de raportul sumă/număr cu peste 0,00501 MW. Mediile cumulative sunt recalculate din sumele propriei agregări. Nu presupunem precizia datelor brute.
- Cele 928 de versiuni recent_fires.js între acb8562 și 714d58b conțin 23.194 chei distincte după dată, oră, latitudine, longitudine și produs, inclusiv 284 puncte până la 29 martie. Creșterea agregatelor este 23.521. Diferența nu poate fi atribuită integral duplicatelor. Vechiul script trunchia un set neordonat la 50.000 și rotunjea pozițiile la 0,001°. Nu ștergem rânduri istorice. În fișierul recent nu există chei duplicate la precizia salvată. Cele 20 de poziții de vârf sunt distincte la cheia dată, poziție și sursă.

## Fluxul nou

Importatorul solicită o fereastră de cinci zile pentru fiecare produs, în dreptunghiul 20,25–29,72 E și 43,61–48,27 N. Verifică structura, data și ora, poziția, valori finite, FRP nenegativ, marcajul D/N și prezența versiunii și încrederii. Nu aplică prag de încredere. Păstrează versiunea și încrederea la punctele recente noi. Nu introduce tip sau încredere fabricate. Cheia SHA-256 include și satelitul la coordonatele primite. Se preiau cheile punctelor recente la tranziție și nu se mai trunchiază registrul. Detectarea revizuirilor sursei cu poziții schimbate rămâne limitată. Un CSV bine format dar incomplet nu poate fi certificat doar din conținut. Nu există credențială disponibilă în sesiune pentru testul live.
