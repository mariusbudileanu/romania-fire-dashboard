# Modernizarea interfeței, proiect ulterior

[Deschide schițele HTML statice](schite.html). Niciuna nu modifică interfața aplicației.

## Observații

Cele trei file sunt ușor de recunoscut, însă obligă utilizatorul să rețină selecții între ecrane. La 390 px lățime, antetul și explicațiile împing harta în jos. Etichetele scurte FRP, UAT și NRT au nevoie de explicații la prima utilizare. Un indicator lipsă trebuie să explice motivul, iar o culoare mai intensă într-un an cu maxim scăzut poate fi ușor interpretată greșit.

Am consultat descrierea și metadatele [NASA Worldview](https://github.com/nasa-gibs/worldview) pentru explorarea temporală și explicarea fiecărui strat și structura de componente [Global Forest Watch](https://github.com/Vizzuality/gfw/tree/master/components/widgets/fires/fire-alerts-simple) pentru separarea alertelor de statisticile agregate. Acestea sunt exemple de documentație și cod, fără evaluare de utilizabilitate a site-urilor live.

| Direcție | Beneficiu | Complexitate | Risc principal | Elemente reutilizate |
|---|---|---|---|---|
| A · Incrementală | Învățare rapidă, spațiu câștigat pe mobil | Mică | Persistă deplasarea între file | HTML, stiluri, filtre, grafice, Leaflet |
| B · Redesign echilibrat | Legătură directă între hartă, profilul UAT și seria anuală | Medie | Selecții incompatibile între tabele | Componente de hartă, calcule verificate, Chart.js, URL, teste |
| C · Explorare avansată | Două perioade sincronizate și export de analize reproductibile | Mare | Necesită arhivă brută, limite versionate, buget de performanță | Metadate, teste, culori și reguli de agregare validate |

**A.** Păstrați filele, reduceți antetul la o linie pe telefon și mutați explicațiile lungi într-un panou accesibil. Afișați filtrul activ, motivul indisponibilității și data sursei lângă fiecare indicator. Adăugați copierea linkului și un tabel accesibil sub fiecare grafic.

**B.** Folosiți o hartă centrală, un selector de interval cu tastatură, o bară de filtre comune pe care le permite schema și un panou lateral pentru zona selectată. Selectarea unui UAT actualizează profilul, seria anuală și tabelul. Datele recente rămân separate. Pe telefon, panoul devine o secțiune pliabilă sub hartă. O comparație între două intervale arată acoperirea și folosește aceeași legendă. Oferiți PNG și CSV cu unități, perioadă, versiunea datelor și limite. URL-ul păstrează zona și filtrele valide.

**C.** Adăugați două hărți legate, diferențe cu scară divergentă centrată pe zero, selecții spațiale și pachete de analiză. Introduceți livrare pe regiuni sau dale vectoriale și agregări în worker după măsurarea timpului de răspuns. Înainte de comparații normalizate asigurați numitorul corect, arhiva versionată și acoperirea comparabilă a senzorilor.

**Recomand B**, începând cu un prototip pentru căutarea unei comune și compararea a doi ani. Folosiți text de bază de 16 px, contrast WCAG AA, paletă secvențială perceptual uniformă, contur sau hașură pentru NoData, focalizare vizibilă și alternative text. Verificați cu utilizatori fără experiență GIS dacă pot explica diferența dintre detecție și incendiu și pot reproduce o selecție dintr-un link. Comparați timpii de încărcare, memoria și rezultatele cu suita actuală.
