# Cum se interpretează FireAtlas România

**Unitatea de numărare este o detecție satelitară de anomalie termică.** Un foc poate fi observat în mai mulți pixeli, de mai mulți sateliți sau la treceri succesive. Sursele industriale pot produce și ele semnale termice. Frecvența detecțiilor depinde de senzori, acoperire și condițiile de observație. Din aceste valori nu se pot stabili numărul incendiilor distincte, suprafața arsă, durata sau riscul local.

## Surse și acoperire

Datele provin din arhiva agregată atribuită României și din actualizările [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/). NRT înseamnă *near real-time*, adică date preliminare publicate cu întârziere și supuse revizuirii. Anii din tabel indică prima valoare pozitivă din arhivă, fără a stabili începutul misiunii sau al unei acoperiri continue.

| Produs cerut la actualizare | Platformă | Rezoluție nominală | Prima valoare pozitivă |
|---|---|---:|---:|
| MODIS_NRT | Terra și Aqua | 1 km | 2000 |
| VIIRS_SNPP_NRT | Suomi NPP | 375 m | 2012 |
| VIIRS_NOAA20_NRT | NOAA-20 | 375 m | 2018 |
| VIIRS_NOAA21_NRT | NOAA-21 | 375 m | 2024 |

Metadatele [MODIS](https://github.com/nasa-gibs/worldview/blob/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/modis/combined/MODIS_Combined_Thermal_Anomalies_All.md) și [VIIRS](https://github.com/nasa-gibs/worldview/tree/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/viirs) descriu produsele. Produsele și criteriile de selecție au variat în timp. Seriile agregate din atlas pot diferi de rezultatele obținute printr-o nouă extragere din arhiva NASA.

În versiunea de referință `scientific-v1.0.0`, totalul de 458.518 înregistrări se regăsește în agregările naționale, administrative și pe grilă. Arhiva respectivă începe în noiembrie 2000 și ajunge până la 15 decembrie 2026, cu 306 luni reprezentate din cele 324 ale anilor atinși. Valorile se pot schimba la actualizări. Pentru 2026, numerele județene au fost reconstruite din agregatele locale, iar grila anuală prin scăderea anilor anteriori din cumulul pe celule. Nu s-au dedus observații individuale din agregate.

## Ce se poate filtra

| Nivel | Date disponibile |
|---|---|
| România | Număr anual, inclusiv pe produs sau zi/noapte. Serie lunară, putere radiativă și comparații între produse pentru selecția națională fără filtru |
| Județe și București | Serii anuale, totaluri pentru intervale de ani și distribuție pe luni calendaristice cumulată pe întreaga arhivă |
| Unități administrativ-teritoriale (UAT) | Totaluri și serii anuale prin cod SIRUTA, cu valori de putere în limita câmpurilor existente |
| Grilă | Celule anuale și cumulate pe pas de 0,1° în ambele direcții |
| Detecții recente | Coordonate, zi, oră UTC și atribute disponibile în fereastra publicată |

Anul de început și cel de sfârșit sunt incluse. Dimensiunile produs, zi/noapte și teritoriu nu sunt disponibile împreună în agregatele istorice. Alegerea unui filtru național înlocuiește selecția incompatibilă. Nu se repartizează proporțional totalurile naționale în teritoriu.

**„—” indică o valoare indisponibilă.** Un zero explicit rămâne zero. Anii anteriori primei valori pozitive a produsului selectat sunt marcați indisponibili. În selecții cu goluri, totalul însumează rândurile disponibile. O lună sau o unitate fără rând nu dovedește absența detecțiilor.

## Indicatori și serii temporale

- **Număr și pondere nocturnă.** Totalul național însumează frecvențele anuale pe produse. Procentul nocturn este `100 × N / (D + N)`, cu marcajele zi/noapte ale produsului. La selecție multiplă, codurile distincte se însumează la același nivel administrativ.
- **Maxime.** Anul cu maxim este primul cu cel mai mare număr pozitiv de detecții. Luna cu maxim folosește totalurile cumulate după numărul lunii în perioada disponibilă. Numărul de luni reprezentate poate diferi de la un an la altul.
- **FRP** (*fire radiative power*) este puterea radiativă estimată în megawați (MW). Maximul se ia din maximele disponibile pentru toate rândurile folosite. Media este suma puterilor împărțită la numărul de detecții. Suma FRP descrie eșantionul și nu măsoară energia eliberată. Pentru întreaga țară și toată arhiva se folosesc totalurile județene rezultate din UAT. În versiunea de referință, sumele agregate pe UAT și grilă diferă cu 4,1 MW. Se păstrează valorile fiecărui tabel.
- **Precizia FRP.** Harta păstrează mediile publicate la nivelul rândului, inclusiv rotunjirile istorice. O medie individuală poate fi disponibilă fără sumă. Nu se deduc sume precise sau maxime din medii rotunjite. Media națională anuală pentru 2026 lipsește. Când un indicator nu este disponibil pentru toate rândurile de pe hartă, harta revine la numărul de detecții. Verificați legenda după schimbarea intervalului.
- **Cumul și medie mobilă.** Cumulul adună valorile cunoscute de la începutul intervalului, păstrând golurile la anii lipsă. Media mobilă cere trei ani consecutivi cu date din interval, inclusiv anul curent. Anii parțiali o pot influența.
- **Tendință.** Panta regresiei liniare este `Σ[(an − media anilor) × număr] / Σ[(an − media anilor)²]`, în detecții pe an, pentru cel puțin doi ani cu date. Include anii parțiali și nu corectează schimbările de senzori. Interpretarea este descriptivă.
- **Matrice lună × an.** Intensitatea culorii crește proporțional cu rădăcina pătrată a raportului dintre numărul din lună și maximul din interval. Tabelul păstrează valorile numerice.
- **Serii istorice fixe.** Sezonalitatea folosește 36 de intervale originale de circa zece zile. Delimitarea exactă și tratarea anilor bisecți sunt necunoscute. Distribuțiile FRP și de încredere au efective istorice proprii. Clasele FRP au lățimi diferite și arată frecvențe. Conversia încrederii MODIS la clase VIIRS nu este documentată. Din aceste distribuții nu se pot recupera exact cuantilele individuale. Tabelul celor mai mari 20 de valori FRP privește întreaga arhivă actualizată.

### Comparații între perioade

În analiza statistică, diferențele directe folosesc intervale naționale fără filtru, de durată egală, cu aceleași produse active în fiecare an, încheiate înainte de data actualizării și cu rânduri în toate cele 12 luni. Un produs este considerat activ dacă are detecții în an. Aceste condiții nu garantează continuitatea trecerilor sau absența golurilor zilnice.

Diferența absolută este `A − B`. Pentru `B > 0`, variația relativă este `100 × (A − B) / B`. Pentru un indicator procentual, diferența absolută se exprimă în puncte procentuale. Abaterea anuală este numărul din anul eligibil minus media anuală a perioadei B. Sunt necesari cel puțin doi ani de referință cu aceleași produse și toate lunile reprezentate. Abaterea nu este un test de semnificație.

## Harta și profilurile teritoriale

Cele 42 de unități de nivel județean includ municipiul București. Geometriile celor 3.186 de UAT sunt legate prin SIRUTA. Căutarea folosește numele și codurile acestor unități. Sursa indicată pentru limitele administrative este [geo-spatial.org](https://geo-spatial.org/). Contururile sunt generalizate și pot diferi de limitele oficiale actuale. Pentru reutilizare, verificați versiunea și licența la sursă.

**Densitate aproximativă** înseamnă `100 × detecții / arie în km²` pentru perioada selectată. Suprafețele se calculează în proiecția echivalentă europeană ETRS89 / LAEA (EPSG:3035). Pentru selecții se însumează ariile unităților alese. Aceste suprafețe nu au statut oficial. Densitatea lipsește dacă o unitate selectată nu are rând în interval. Indicatorul nu corectează durata, numărul de sateliți sau frecvența trecerilor.

- **Coroplete și grilă.** Clasele au praguri superioare incluse. Intervalele egale împart amplitudinea în părți egale. Cuantilele folosesc pozițiile `ceil(i × n / k)` în seria ordonată de n valori pentru k clase. Fisher–Jenks minimizează suma pătratelor abaterilor față de mediile claselor, ponderând valorile distincte cu frecvența lor. Pragurile manuale se aplică în domeniul observat. Pragurile repetate se unesc, iar valorile egale rămân împreună.
- **Comparații pe hartă.** Hărțile alăturate folosesc un domeniu comun. În modul diferență, numai unitățile cu valori în ambele perioade pot primi o valoare A − B. Scara divergentă are zero în centru și praguri la o treime și două treimi din maximul absolut, în ambele direcții. Diferențele pe hartă cer perioade de aceeași durată și aceleași condiții naționale de acoperire ca în analiza statistică. Interpretarea locală rămâne descriptivă, deoarece acoperirea produselor pe teritoriu nu poate fi verificată.
- **Selecție și rang.** Dreptunghiul de selecție folosește centrul dreptunghiului de încadrare al fiecărei geometrii. Rangurile ordonează descrescător valorile indicatorului în teritoriul și intervalul afișate. Egalitățile păstrează ordinea rândurilor. În comparație, rangul corespunde perioadei A. Pe straturile de grilă, lista ordonează județele. Media teritorială din profil este media aritmetică a numerelor de detecții ale unităților incluse în clasament. Ponderea națională a selecției este `100 × detecții locale / detecții naționale` în același interval. Gri sau gol indică lipsa rândului ori a perechii necesare.
- **Simboluri și hartă termică.** Grila are pasul de 0,1°, cu suprafețe fizice variabile după latitudine. Centrele de celulă sunt poziții de agregare. Nu reprezintă coordonate observate ale focurilor. Simbolurile au raza `max(1, 14 × √(valoare / maxim))` în pixeli la maxim pozitiv. Harta termică folosește centrele cu ponderi `√(valoare / maxim)`, rază 18 px, estompare 20 px și nivel de referință 8. Intensitatea relativă depinde de zoom și suprapunere. Pentru detecții pe 100 km² folosiți stratul administrativ.

## Fluxul recent

[API-ul FIRMS](https://firms.modaps.eosdis.nasa.gov/api/area/) este interogat pentru cele patru produse într-o fereastră de cinci zile UTC, în dreptunghiul 20,25–29,72° E și 43,61–48,27° N. Ultima zi este parțială. Marcajul de vechime apare la peste 12 ore de la generare. El depinde de ceasul dispozitivului și nu certifică starea serviciului NASA. În afara acestei ferestre, graficele lunare ale atlasului nu permit identificarea detecțiilor individuale.

Fiecare produs FIRMS are o stare de disponibilitate proprie. Dacă o sursă este indisponibilă sau răspunsul conține date nevalide, panoul poate afișa o actualizare parțială. Dacă toate sursele sunt indisponibile sau fără observații, rămân afișate ultimele date disponibile. Consultați data și ora UTC înainte de a interpreta rezultatele.

În secțiunea „Starea surselor FIRMS”, numărul de observații primite pentru fiecare produs include și punctele care nu îndeplinesc criteriile de atribuire teritorială. După o întrerupere, unele observații pot apărea cu întârziere.

Pentru comparații temporale, selectați același produs și perioade cu acoperire comparabilă. Introducerea VIIRS și schimbările constelației pot produce discontinuități.

### Interpretarea datelor locale

Poziția unui pixel din apropierea unei limite administrative poate fi incertă. La scara hărții, contururile au rol orientativ.

Pentru detecțiile recente, centrul pixelului trebuie să se afle în interiorul unei singure unități administrativ-teritoriale. Punctele aflate pe o limită, în afara teritoriului sau cu atribuire ambiguă sunt excluse din totalurile locale. În seriile istorice, criteriile de atribuire au variat. Diferențele dintre unitățile vecine se interpretează cu prudență.

Pentru identificarea observațiilor repetate se folosesc data, ora, poziția, produsul și platforma satelitară. O corecție a coordonatelor poate face ca aceeași observație să apară de două ori.

Încrederea se citește în convenția produsului atunci când este disponibilă. Importul nu aplică un prag comun de încredere. În fereastra selectată, numărul și media FRP folosesc doar punctele atribuite care trec filtrul de produs. Simbolurile recente codifică FRP cu praguri de 2, 5, 15 și 50 MW și raza în pixeli `min(18, 4 + 1,2 × √FRP)`. Zero înseamnă că fișierul disponibil nu conține puncte eligibile pentru filtrele alese. Un fișier lipsă, neactualizat sau invalid nu poate confirma absența detecțiilor.

### Copernicus Sentinel-3

Modulul experimental permite explorarea separată a observațiilor SLSTR dintr-un fișier CSV local. Filtrele disting platformele S3A și S3B. Percentila 95 folosește rangul superior. Observațiile rămân separate de seria FIRMS. Pentru citare, păstrați sursa, versiunea produsului, data interogării și criteriile de selecție.

## Sursele fundalului cartografic

Datele [Natural Earth](https://www.naturalearthdata.com/) la scara 1:10.000.000, de Tom Patterson, Nathaniel Vaughn Kelso și colaboratorii, sunt în [domeniul public](https://github.com/nvkelso/natural-earth-vector/blob/ca96624a56bd078437bca8184e78163e5039ad19/LICENSE.md). Fundalul oferă orientare geografică și nu intervine în atribuirea detecțiilor ori în calculul ariilor.

[Relieful SR_HR](https://github.com/nvkelso/natural-earth-raster/tree/f04832c819e7a203d159dffe93cd9245332d6b33/10m_rasters/SR_HR) cu pas de un minut de arc este decupat la 12–38° E, 38–53° N, reeșantionat pe rânduri pentru Web Mercator (EPSG:3857) și deschis la culoare. [Hidrografia și granițele](https://github.com/nvkelso/natural-earth-vector/tree/ca96624a56bd078437bca8184e78163e5039ad19/geojson) sunt decupate în aceeași fereastră, simplificate la 0,004° și cuantizate la 0,0001°. Hidrografia este selectivă. Unele granițe sunt disputate.
