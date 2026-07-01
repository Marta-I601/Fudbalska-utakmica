## Sta projekat radi
Implementirano je nekoliko upita:

1. *SerbiaMatches*
   - Racuna procente pobeda, neresenih i poraza reprezentacije Srbije protiv drugih timova.
   - Rezultati se prikazuju u tabeli sa procentima.

2. *LateGoals*
   - Analizira utakmice gde je postignuto ≥4 gola posle 60og minuta.
   - Spaja podatke iz goalcorers.csv i results.csv.
   - Dodata logika da ignorise nevalidne vrednosti (NA) u koloni minute.

3. *WorldCupGoals*
   - Racuna ukupan broj golova reprezentacija na FIFA World Cup-u.
   - Dodaje kolonu sa kontinentom.
   - Ispisuje najbolje timove po kontinentima.
   - I ovde je stavljeno da ignoriše NA vrednosti u rezultatima.

4. *CleanSheets*
   - Analizira najduzi niz utakmica bez primljenog gola (clean sheet).
   - Koristi Spark Window funkcije.
   - Dodata logika da ignorise NA vrednosti u rezultatima.

## Kako se pokrece

1. Pokrenuti `Main.java` u Eclipse-u.
2. Rezultati će se pojaviti u konzoli.

