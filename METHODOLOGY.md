# Cum se interpretează FireAtlas România

**Unitatea de numărare este o detecție satelitară de anomalie termică.** Un foc poate fi observat în mai mulți pixeli, de mai mulți sateliți sau la treceri succesive. Sursele industriale pot produce și ele semnale termice. Frecvența detecțiilor depinde de senzori, acoperire și condițiile de observație. Din aceste valori nu se pot stabili numărul incendiilor distincte, suprafața arsă, durata sau riscul local.

## Surse și acoperire

Atlasul reunește observațiile [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) înregistrate din noiembrie 2000. Pentru fiecare produs și lună folosim o singură serie. Datele standard (SP) înlocuiesc integral datele preliminare (NRT) după verificarea lunii. Înregistrările NRT pot fi revizuite. Anul din tabel indică prima detecție disponibilă în atlas. Acoperirea satelitară poate fi discontinuă.

| Produs | Platformă | Rezoluție nominală | Prima valoare pozitivă |
|---|---|---:|---:|
| MODIS | Terra și Aqua | 1 km | 2000 |
| VIIRS_SNPP | Suomi NPP | 375 m | 2012 |
| VIIRS_NOAA20 | NOAA-20 | 375 m | 2018 |
| VIIRS_NOAA21 | NOAA-21 | 375 m | 2023 |

Metadatele [MODIS](https://github.com/nasa-gibs/worldview/blob/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/modis/combined/MODIS_Combined_Thermal_Anomalies_All.md) și [VIIRS](https://github.com/nasa-gibs/worldview/tree/82bf1403b383807e824252983a0c0d67c242f578/config/default/common/config/metadata/layers/viirs) descriu produsele. Produsele și criteriile de selecție au variat în timp. Seriile agregate din atlas pot diferi de rezultatele obținute printr-o nouă extragere din arhiva NASA.

Pentru 2000–2025, seria de referință folosește exporturile naționale standard. Din ianuarie 2026, datele provin din [arhiva lunară](FIRMS_ARCHIVE.md) extrasă pentru un dreptunghi în jurul României. Schimbarea selecției geografice poate afecta comparațiile între ani, în special în apropierea frontierei.

Toate agregările folosesc data de achiziție UTC. NOAA-21 contribuie din martie 2023. O lună fără rânduri rămâne necompletată. Schimbările de acoperire pot modifica totalurile chiar dacă activitatea la sol rămâne aceeași.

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
- **FRP** (*fire radiative power*) este puterea radiativă estimată în megawați (MW). Maximul se ia din maximele disponibile pentru toate rândurile folosite. Media este suma puterilor împărțită la numărul de detecții. Suma FRP descrie eșantionul și nu măsoară energia eliberată. Pentru întreaga țară și toată arhiva se folosesc totalurile județene rezultate din UAT.
- **Precizia FRP.** Sumele și maximele se calculează din observațiile individuale. Mediile pe rând se rotunjesc la două zecimale. Pentru intervale și grupuri de teritorii, media ponderată folosește suma FRP și efectivul, evitând media mediilor rotunjite.
- **Cumul și medie mobilă.** Cumulul adună valorile cunoscute de la începutul intervalului, păstrând golurile la anii lipsă. Media mobilă cere trei ani consecutivi cu date din interval, inclusiv anul curent. Anii parțiali o pot influența.
- **Tendință.** Panta regresiei liniare este `Σ[(an − media anilor) × număr] / Σ[(an − media anilor)²]`, în detecții pe an, pentru cel puțin doi ani cu date. Include anii parțiali și nu corectează schimbările de senzori. Interpretarea este descriptivă.
- **Matrice lună × an.** Intensitatea culorii crește proporțional cu rădăcina pătrată a raportului dintre numărul din lună și maximul din interval. Tabelul păstrează valorile numerice.
- **Distribuții pentru întreaga arhivă.** Sezonalitatea grupează fiecare lună în zilele 1–10, 11–20 și 21–ultima zi, inclusiv 29 februarie în anii bisecți. Clasele FRP au lățimi diferite și includ pragul inferior. Graficul de încredere separă clasele VIIRS de scorurile MODIS grupate în intervalele 0–29, 30–79 și 80–100. Înălțimea barelor reprezintă frecvența. Tabelul maximelor afișează 20 de observații individuale.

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

## Calendar zilnic și persistență pe grila de 5 km

[Calendarul](https://mariusbudileanu.github.io/romania-fire-dashboard/calendar.html) folosește aceeași selecție de observații ca atlasul. Ziua implicită este ziua UTC. Opțiunea „Ora României” convertește momentul achiziției în fusul Europe/Bucharest, inclusiv ora de vară, înainte de filtrarea după ani. Din acest motiv totalurile pe zi, lună sau an pot diferi de cele din celelalte file. Un câmp gol în CSV indică o zi fără înregistrări în selecție. Lipsa observațiilor poate reflecta acoperirea satelitară, norii sau limitele produselor.

Poziția fiecărui centru de pixel este transformată din WGS84 în ETRS89-LAEA Europe (EPSG:3035). Coordonatele colțului sud-vestic în metri sunt 5.000 × partea întreagă inferioară a fiecărei coordonate împărțite la 5.000. Celulele includ marginile de vest și sud. Identificatorul E…N… indică poziția colțului în kilometri. GeoJSON conține colțurile transformate în longitudine și latitudine WGS84. Pentru calcule exacte de suprafață folosiți coordonatele metrice din atribute și latura de 5.000 m.

Ziua activă este o dată calendaristică distinctă cu cel puțin o detecție. O zi observată în mai multe celule este numărată o singură dată în bilanțul teritoriului. Numărul de ani activi se calculează similar. Seria maximă este cea mai lungă succesiune de zile active consecutive, inclusiv peste Anul Nou, în perioada aleasă. La egalitate se raportează prima serie. O zi fără înregistrări întrerupe seria. Pentru o zi selectată indicatorii hărții se limitează la acea zi.

Harta arată celulele cu observații. Filtrul județean se aplică detecțiilor înainte de agregare, iar celulele de margine sunt afișate integral. Grila de 5 km este distinctă de grila unghiulară din fila Hartă. Persistența descrie repetarea semnalului termic, inclusiv la surse industriale. Nu stabilește continuitatea unui incendiu, suprafața arsă sau riscul local.

## Fluxul recent

[API-ul FIRMS](https://firms.modaps.eosdis.nasa.gov/api/area/) acoperă dreptunghiul 20–30° E și 43,5–48,5° N. Fila afișează ultimele cinci zile UTC ale arhivei. Ziua curentă este parțială. Marcajul de vechime apare la peste 12 ore de la actualizare și depinde de ceasul dispozitivului.

Fiecare produs are o stare de disponibilitate proprie. Dacă o verificare eșuează, rămâne vizibilă ultima versiune publicată. Consultați data și ora UTC înainte de a interpreta rezultatele.

În secțiunea „Starea surselor FIRMS”, numărul de observații primite pentru fiecare produs include și punctele care nu îndeplinesc criteriile de atribuire teritorială. După o întrerupere, unele observații pot apărea cu întârziere.

Pentru comparații temporale, selectați același produs și perioade cu acoperire comparabilă. Introducerea VIIRS și schimbările constelației pot produce discontinuități.

### Interpretarea datelor locale

Poziția unui pixel din apropierea unei limite administrative poate fi incertă. La scara hărții, contururile au rol orientativ.

Centrul pixelului trebuie să se afle în interiorul unei singure unități administrativ-teritoriale. Punctele aflate pe o limită, în afara teritoriului sau cu atribuire ambiguă sunt excluse. Pozițiile noi sunt atribuite provizoriu pe baza contururilor de afișare până la verificarea cu limitele de referință. Diferențele dintre unitățile vecine se interpretează cu prudență.

Cheia observației include momentul UTC la minut, satelitul și coordonatele la precizia disponibilă. În arhiva standard istorică, înregistrările cu aceeași cheie și valori radiometrice contradictorii sunt izolate. O modificare a coordonatelor în fluxul preliminar poate schimba cheia. Reprocesarea lunară standard poate modifica atât totalurile, cât și atribuirile.

Încrederea se citește în convenția produsului atunci când este disponibilă. Importul nu aplică un prag comun de încredere. În fereastra selectată, numărul și media FRP folosesc doar punctele atribuite care trec filtrul de produs. Simbolurile recente codifică FRP cu praguri de 2, 5, 15 și 50 MW și raza în pixeli `min(18, 4 + 1,2 × √FRP)`. Zero înseamnă că fișierul disponibil nu conține puncte eligibile pentru filtrele alese. Un fișier lipsă, neactualizat sau invalid nu poate confirma absența detecțiilor.

### Surse termice, sezonalitate și tendințe

[Profilul multianual](https://mariusbudileanu.github.io/romania-fire-dashboard/calendar.html?view=research) folosește observații standard FIRMS în UTC până la 31 decembrie 2025. Se analizează separat fiecare satelit, începând cu primul an calendaristic ulterior debutului seriei sale. Un an intră în calcul dacă la nivel național există detecții ale satelitului în fiecare lună înainte de filtrarea după tip sau teritoriu. Anii sunt enumerați în interfață și în exporturi. Criteriul poate exclude și luni cu activitate redusă. Nu garantează observarea continuă a fiecărei celule.

**Surse statice.** Tipul 2 din [clasificarea FIRMS](https://www.earthdata.nasa.gov/data/tools/firms/faq) indică alte surse terestre statice. Pentru fiecare celulă de 5 km se numără zilele UTC distincte cu tip 2, anii distincți și detecțiile diurne și nocturne. Pragul exploratoriu de recurență este de cel puțin 30 de zile cumulate și cel puțin trei ani distincți. Simbolul marchează centrul celulei. Activitatea industrială este o explicație posibilă, care necesită confirmare. Filtrul de excludere păstrează celelalte tipuri și observațiile neclasificate. Tipul 0 desemnează vegetație prezumată. O observație termică nu confirmă un incendiu.

**Sezonalitate.** Pentru fiecare lună, suma detecțiilor se împarte la numărul anilor eligibili, inclusiv anii fără înregistrări în selecția locală. Profilul zilnic folosește aceeași regulă pentru fiecare dată calendaristică, cu 29 februarie raportat doar la anii bisecți. Fără ani eligibili pentru o dată, media rămâne lipsă. Valorile sezoniere sunt sumele mediilor lunare din martie–mai și iunie–august. Tabelul anual arată toate lunile aflate la egalitate pentru maximul pozitiv. Comparația teritoriilor folosește numere absolute.

**Tendințe spațiale.** Pentru cel puțin zece ani eligibili se testează toate celulele naționale cu cel puțin o detecție în selecția de satelit și tip. Într-un an eligibil fără detecții într-o celulă se înscrie zero pentru numărul înregistrărilor. Panta Sen este mediana pantelor tuturor perechilor de ani, folosind distanța reală în ani. Testul Mann–Kendall bilateral utilizează suma semnelor diferențelor, aproximația normală cu corecție de continuitate și varianța ajustată pentru egalități. Seriile constante au p = 1. Valorile q reprezintă p ajustat prin procedura Benjamini–Hochberg pe familia națională a selecției curente, cu prag de 0,05. Direcția unui rezultat semnificativ urmează semnul statisticii Mann–Kendall. Pentru celelalte celule se afișează semnul pantei Sen.

Aceste analize sunt exploratorii. Frecvența observațiilor, deriva orbitală, norii, dependența spațială și autocorelația temporală pot afecta rezultatele. Corecția nu acoperă comparațiile între selecții succesive. Selectarea unui singur satelit limitează efectul adăugării altor senzori. Persistența și tendințele detecțiilor nu măsoară direct numărul incendiilor sau suprafața arsă.

### Copernicus Sentinel-3

Modulul experimental permite explorarea separată a observațiilor SLSTR dintr-un fișier CSV local. Filtrele disting platformele S3A și S3B. Percentila 95 folosește rangul superior. Observațiile rămân separate de seria FIRMS. Pentru citare, păstrați sursa, versiunea produsului, data interogării și criteriile de selecție.

## Sursele fundalului cartografic

Datele [Natural Earth](https://www.naturalearthdata.com/) la scara 1:10.000.000, de Tom Patterson, Nathaniel Vaughn Kelso și colaboratorii, sunt în [domeniul public](https://github.com/nvkelso/natural-earth-vector/blob/ca96624a56bd078437bca8184e78163e5039ad19/LICENSE.md). Fundalul oferă orientare geografică și nu intervine în atribuirea detecțiilor ori în calculul ariilor.

[Relieful SR_HR](https://github.com/nvkelso/natural-earth-raster/tree/f04832c819e7a203d159dffe93cd9245332d6b33/10m_rasters/SR_HR) cu pas de un minut de arc este decupat la 12–38° E, 38–53° N, reeșantionat pe rânduri pentru Web Mercator (EPSG:3857) și deschis la culoare. [Hidrografia și granițele](https://github.com/nvkelso/natural-earth-vector/tree/ca96624a56bd078437bca8184e78163e5039ad19/geojson) sunt decupate în aceeași fereastră, simplificate la 0,004° și cuantizate la 0,0001°. Hidrografia este selectivă. Unele granițe sunt disputate.

## Evenimente termice candidate · modul experimental

[Catalogul](https://mariusbudileanu.github.io/romania-fire-dashboard/events.html) folosește arhiva standard FIRMS din 1 noiembrie 2000 – 31 decembrie 2025. Din 433.893 de detecții, 401.425 au tipul 0, vegetație prezumată. Sunt excluse tipurile 2 și 3. Catalogul rămâne fix între reviziile arhivei istorice. Datele recente se consultă separat.

Se leagă două centre de pixeli dacă distanța euclidiană în EPSG:3035 este cel mult 1.500 m și diferența absolută a momentelor UTC este cel mult 12 ore. Gruparea folosește componente conexe pe întreaga serie. Legăturile succesive pot reuni focare independente, iar o pauză de observare poate separa același incendiu. Cele 73.650 de componente cu cel puțin două detecții includ 292.169 observații. Alte 109.256 rămân izolate. Aceste valori nu estimează direct numărul de incendii.

Codul FA include anul inițial și poziția primei detecții în seria de tip 0 ordonată după UTC, platformă, latitudine și longitudine. Identificatorul este specific acestei revizii. Filtrarea după anul inițial sau oricare dintre teritoriile implicate păstrează grupurile întregi. Totalurile județene se pot suprapune. Centrele de pe hartă sunt medii ale coordonatelor geografice.

### Timp, geometrie și putere radiativă

Redarea cumulativă avansează cu un pas pentru fiecare minut UTC distinct observat. Pauzele fără date nu se interpolează. Intervalul observat poate fi zero. O achiziție este definită operațional printr-o pereche satelit–minut. O singură trecere poate include mai multe minute. Graficul folosește timpul real și prezintă maximul, media aritmetică sau suma FRP pe achiziție în MW. Media din fișă folosește toate detecțiile grupului. Diferențele dintre senzori și numărul pixelilor afectează comparațiile.

Diametrul este cea mai mare distanță între centre. Conturul concav GEOS folosește raportul 0,35 fără goluri. Elipsa se centrează pe media pozițiilor în EPSG:3035, cu axele principale ale covarianței populației și semiaxe de o abatere standard. La afișare elipsa folosește o aproximare locală în coordonate geografice. Formele descriu întregul grup, inclusiv în timpul redării. Se omit formele degenerate, invalide și cu semiaxa mică estimată sub 1 m. Niciuna nu delimitează suprafața arsă.

### Sensibilitate și interpretare

Comparația interactivă combină 1, 1,5 și 2 km cu 6, 12 și 24 de ore. Regruparea națională include și punctele inițial izolate. Se afișează reuniunea tuturor componentelor care conțin măcar un membru inițial, inclusiv componentele cu un singur punct. Culorile au sens doar în scenariul afișat. Fișa și exporturile descriu grupul de bază. Stabilitatea cere aceiași membri la ambele extreme. Filtrul prudent reține grupurile stabile cu cel puțin două achiziții, interval de cel mult 12 ore și diametru de cel mult 3 km. Selecția favorizează observările repetate. Validarea față de evenimente independente rămâne necesară.

Pentru contextul episodului din Delta Dunării, vezi figurile 3 și 5 din Budileanu M, Serban ID, Constantinescu S (2025). [A paradigm shift in monitoring the Danube Delta (Romania): Insights from Earth Observation Data](https://doi.org/10.3897/saddi.30.160580). *Scientific Annals of the Danube Delta Institute* 30, 55–66. Articolul documentează activitatea din februarie 2025 prin mai multe surse de observare a Pământului. Unele observații FIRMS sunt comune celor două analize, iar corespondența individuală a grupurilor cu incendiile din teren rămâne incertă.

## Acoperirea terenurilor în 2018

Fila [Terenuri](https://mariusbudileanu.github.io/romania-fire-dashboard/land.html) asociază detecțiile NASA FIRMS de tip 0 (presupuse incendii de vegetație) din anul 2018 UTC cu ediția CORINE Land Cover 2018. Din 24.778 de centre, două se află în celule fără date. Analiza cuprinde 24.776 de detecții clasificate. Mai multe observații pot descrie același incendiu. Asocierea descrie terenul la centrul pixelului și nu permite estimarea suprafeței arse sau extrapolarea la alți ani.

Clasa provine din celula rasterului original care conține centrul detecției. Pentru a evalua sensibilitatea la poziție, comparăm această clasă cu majoritatea strictă dintr-o fereastră de 3 × 5 celule pentru VIIRS și 9 × 13 pentru MODIS (coloane × rânduri). Excludem din această verificare ferestrele incomplete sau cu valori lipsă. Ferestrele aproximează vecinătatea centrului, iar amprenta reală variază cu geometria observației.

Procentele folosesc totalul detecțiilor clasificate după filtrare. Estimăm suprafața fiecărei clase prin numărarea celulelor valide pe o grilă europeană echivalentă EPSG:3035 cu pasul de 50 m, folosind vecinul cel mai apropiat. Densitatea reprezintă numărul de detecții selectate la 100 km² din clasa respectivă în teritoriul ales. Valorile pentru clase cu suprafețe mici sunt sensibile la fiecare observație.

Conține date modificate ale Uniunii Europene, [Copernicus Land Monitoring Service, CORINE Land Cover 2018](https://land.copernicus.eu/en/products/corine-land-cover/clc2018).
