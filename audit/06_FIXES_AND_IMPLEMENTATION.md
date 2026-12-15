# Implementare

Registrul detaliază 27 de constatări. Pentru 24 există o corecție sau o limitare explicită a funcției incorecte. R25–R27 rămân deschise. R18 corectează atribuirea viitoare și semantica afișării, fără a reclasifica retrospectiv fiecare punct. Niciun total istoric nu a fost redus pentru a masca diferențe.

- scripts/reconcile.py migrează copia inițială și păstrează seriile închise. scripts/update_data.py separă descărcarea, validarea CSV, atribuirea geografică și agregarea. scripts/validate.py citește independent artefactele și verifică egalitățile înainte de publicare.
- dashboard.js păstrează structura aplicației, panourile și straturile. Selectorii sincronizează indicatorii pe care agregatele îi permit. Informațiile de clasament sunt legate direct de rânduri. Harta gestionează încărcările suprapuse prin versiunea cererii. Exporturile folosesc titlu, perioadă, legendă sau context și limitările arhivei. Pagina semnalează lipsa sincronizării între totalurile fișierelor.
- Comparația pe județe folosește suma seriilor pentru vârf și afișează panta descriptivă numai unde există suficiente rânduri. Nu se mai afirmă stabilitate pe baza unui prag arbitrar. Nu se afișează tipul inventat de pipeline-ul istoric.
- Fluxul de date păstrează orarul, cere toate cele patru surse și nu suprascrie main la conflict. Testele publice sunt separate de actualizare și folosesc numai permisiuni de citire.
