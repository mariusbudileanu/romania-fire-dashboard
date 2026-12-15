# Ce măsoară aplicația

Unitatea statistică este o înregistrare a unei anomalii termice din arhiva atribuită României. Trecerea unui alt satelit, alt pixel sau alt moment poate produce o nouă înregistrare pentru același foc. Sunt posibile surse industriale. Nu se estimează evenimente distincte, suprafețe arse sau densități pe km².

## Indicatori

- Totalul este suma frecvențelor pe an și produs. Zi/noapte folosește atributul D/N, procentul nocturn este 100 × N/(D+N). Comparația județelor însumează două serii distincte. Un an lipsă rămâne gol. Vârful este prima perioadă cu total pozitiv maxim. Luna se cumulează după numărul calendaristic în intervalul ales.
- FRP este putere radiativă estimată, în MW. Media folosește suma disponibilă împărțită la număr. Maximul este cea mai mare putere observată. Suma puterilor e o statistică a eșantionului, fără integrare în timp. Nu are unități de energie. Seria 2026 nu are medie națională anuală recuperabilă. Pentru toată arhiva folosim sumele UAT. Mediile anuale istorice de celulă și UAT rămân cele stocate, cu precizia limitată de rotunjirile anterioare. Mediana nu se poate determina exact din histogramă.
- Panoul județean compară fiecare valoare cu media aritmetică a județelor care au acel indicator, inclusiv București. Media mediilor județene are ponderi egale între județe. Panta descriptivă este Σ((an−media anilor) × n)/Σ(an−media anilor)² pentru anii cu rânduri, fără imputare. Nu estimează schimbarea riscului. Rangul este poziția în ordinea descrescătoare a metricii pentru perioada și zona afișate. Egalitățile păstrează ordinea rândurilor.
- Selectarea unei surse, a perioadei zi/noapte sau a județului înlocuiește selecția incompatibilă. Nu există tabel comun pentru aceste dimensiuni. Pentru județe există distribuția pe luni doar pe întreaga arhivă. Datele anterioare primei valori pozitive a unui produs sunt marcate indisponibile la selecția acelui produs. Pentru intervale fără rânduri sau indicatori indisponibili apare „—”. Un zero explicit rămâne zero.
- Harta are perioadă independentă, anuală sau cumulată pe întreaga arhivă. Nu există strat de densitate normalizat, interval mobil sau cumul progresiv. La schimbarea perioadei, o metrică incompletă revine la număr cu avertisment. Metoda culorilor și a grilei este descrisă în audit/04_GIS_AND_CARTOGRAPHIC_AUDIT.md.
- Modul recent folosește date UTC. Fereastra cuprinde ziua generării și cele patru zile anterioare. Totalul și FRP se referă doar la punctele atribuite. Un zero aici înseamnă zero puncte eligibile în fișier. În afara ferestrei se afișează numai contextul lunar, fără poziții sau statistici zilnice fictive.

## Surse și precizie

Vezi audit/02_DATA_AND_SCIENTIFIC_AUDIT.md. Seria pe 36 de intervale și histogramele sunt instantanee fixe, cu efective diferite. Durata exactă a fiecărei decade și tratarea zilei bisecte în seria inițială nu sunt documentate. Codul nu le transformă în date calendaristice precise. Datele recente pot fi revizuite de furnizor. Fișierele agregate nu permit corectarea retrospectivă integrală.
