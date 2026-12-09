# Projekat 2: Izloženost škola zagađenju od saobraćaja u Novom Pazaru i efekat električnih vozila

Sistemi za obradu i analizu velikih podataka, 2025/26. Predlog dizajna, 9. decembar 2026.

Student: Džemil Dupljak

## 1. Cilj

Simulirati saobraćaj u Novom Pazaru pomoću SUMO simulatora, slati podatke o vozilima na Apache Kafka i u realnom vremenu pratiti zagađenje i buku oko škola i vrtića. Obrada se radi na dva načina, pomoću Spark Structured Streaming i Apache Flink, a zatim se porede njihove performanse.

Pitanja na koja projekat odgovara:

- Koje škole i vrtići su najizloženiji zagađenju (CO2, CO, HC, NOx, PMx) i buci, i u koje doba dana?
- Koliko vozila prolazi ulicama oko škola za vreme jutarnjeg dolaska dece (7:00 do 8:30)?
- Koliko bi se smanjila emisija oko škola kada bi deo vozila bio električan?
- Da li zatvaranje centra za saobraćaj smanjuje zagađenje ili ga samo premešta u okolne ulice?

Pored obrade koju zahteva postavka, sistem u realnom vremenu šalje **upozorenja** kada emisija ili buka oko škole pređe zadati prag.

## 2. Podaci

### 2.1 Simulacija

Mreža puteva preuzima se iz OpenStreetMap-a i pretvara u SUMO mrežu alatom `netconvert`, uz zadržavanje naziva ulica. Saobraćajna potražnja generiše se alatom `randomTrips.py`, sa jutarnjim i popodnevnim špicem. Vozila su automobili, autobusi i kamioni.

| Scenario | Opis |
|---|---|
| A, današnje stanje | sva vozila na benzin i dizel |
| B, električna vozila | 20% automobila zamenjeno električnim (bez izduvne emisije) |
| C, pešačka zona | ulice u užem centru zatvorene za saobraćaj, ista potražnja |

Sva tri scenarija koriste istu potražnju i isto seme slučajnih brojeva, pa se razlike mogu pripisati samo promeni scenarija.

Simulacija daje `emission-output` i `fcd-output`, sa korakom od jedne sekunde. Cilj je oko 1 GB podataka ukupno. Trajanje simulacije i gustina saobraćaja podešavaju se dok se ta veličina ne dostigne.

Saobraćaj je **sintetički**. Rezultati pokazuju rad sistema i relativne razlike između scenarija, a ne stvarno izmereno stanje u gradu.

### 2.2 Zapis o vozilu

Dva izlaza spajaju se po vremenu i identifikatoru vozila u jednu CSV datoteku po scenariju.

| Polje | Opis |
|---|---|
| `scenario` | A, B ili C |
| `time` | vreme simulacije pretvoreno u datum i sat |
| `vehicle_id`, `vehicle_type` | vozilo i tip (uključujući električni) |
| `lat`, `lon` | položaj |
| `speed` | brzina (m/s) |
| `edge_id`, `street` | deonica i naziv ulice |
| `co2`, `co`, `hc`, `nox`, `pmx` | emisija (mg/s) |
| `noise` | buka (dB) |

### 2.3 Škole i vrtići

Iz OpenStreetMap-a se preuzimaju sve škole i vrtići na području Novog Pazara (`amenity=school`, `amenity=kindergarten`): naziv, tip i položaj. Čuvaju se u GeoJSON datoteci. Spisak se ručno proverava, jer neke škole mogu biti ucrtane samo kao zgrada.

## 3. Arhitektura

```
 SUMO (A, B, C) --> XML --> priprema --> CSV
                                          |
                                     [producer]
                                          |
                               Kafka: vehicle-data
                          |                         |
          Spark Structured Streaming          Apache Flink
                          |                         |
           Kafka: results, alerts (po jedan par topic-a za svaki sistem)
                                          |
                            [consumer + Folium] --> mapa (HTML)
```

Sve komponente pokreću se kao Docker kontejneri. Spark i Flink klaster ne rade istovremeno, da merenja ne bi uticala jedno na drugo.

| Komponenta | Zadatak |
|---|---|
| `simulation/` | mreža, potražnja, tri scenarija, spajanje izlaza |
| `producer/` | čita CSV slog po slog i šalje na Kafka, sa podesivom brzinom reprodukcije |
| `spark_app/` | PySpark Structured Streaming aplikacija |
| `flink_app/` | PyFlink aplikacija (Table API / SQL) |
| `map/` | čita rezultate i upozorenja i pravi Folium mapu |
| `analysis/` | poređenje scenarija i grafikoni |
| `benchmark/` | merenja performansi |

PyFlink Table API i Spark DataFrame API izvršavaju se unutar JVM-a, bez Python funkcija po zapisu. Zato je poređenje ravnopravno, a obe aplikacije su na istom jeziku.

## 4. Obrada tokova

### 4.1 Ulazni argumenti

| Argument | Značenje |
|---|---|
| `--window-type` | `tumbling` ili `sliding` |
| `--window-size` | dužina prozora u sekundama |
| `--slide` | korak za `sliding` prozor |
| `--attributes` | npr. `co2,nox,noise` |
| `--radius-m` | poluprečnik oko škole, podrazumevano 150 m |
| `--thresholds` | pragovi za upozorenja, npr. `nox=500,noise=65` |

```bash
spark-submit app.py --window-type sliding --window-size 300 --slide 60 \
  --attributes co2,nox,noise --radius-m 150 --thresholds nox=500,noise=65
```

### 4.2 Rezultati po prozoru

**Zagađenje oko škole:** zbir emisije (mg) i prosečna vrednost po zapisu za svaki izabrani gas. Buka se ne sabira i ne usrednjava direktno, jer je decibel logaritamska jedinica. Računa se energetski prosek: `10 * log10(avg(10^(L/10)))`.

**Saobraćaj:** broj **različitih** vozila po ulici i u krugu oko škole. Brojanje zapisa bi isto vozilo brojalo svake sekunde.

**Upozorenja:** kada vrednost u prozoru pređe prag, na topic `alerts` šalje se zapis sa nazivom škole, prozorom, atributom, vrednošću i pragom. Pragovi su parametri, a ne zakonske granice, jer se porede sa sintetičkim podacima.

Rezultati se šalju na Kafka kao JSON: scenario, vrsta rezultata, početak i kraj prozora, naziv škole ili ulice, položaj i vrednosti.

### 4.3 Vreme i prozori

Prozori se računaju prema vremenu događaja (vreme iz simulacije), uz watermark za zakasnele zapise. Rezultat prozora šalje se kada se prozor zatvori. Producer na kraju šalje završni zapis sa kasnijim vremenom, da bi se zatvorili i poslednji prozori.

Prostorno spajanje je spajanje toka sa malom statičkom tabelom škola, uz haversine udaljenost.

## 5. Poređenje scenarija i zaključci

Rezultati sva tri scenarija čuvaju se i porede posle obrade:

- rang lista škola po izloženosti u jutarnjem periodu, za scenario A
- promena emisije oko svake škole u scenarijima B i C u odnosu na A, u procentima
- broj upozorenja po školi i scenariju
- ulice u kojima scenario C povećava saobraćaj

Zaključak projekta zasniva se samo na ovim rezultatima. Na mapi se prikazuju škole obojene po izloženosti, ulice po broju vozila i upozorenja.

## 6. Obrada grešaka

- Neispravni argumenti (npr. `--slide` veći od prozora, nepoznat atribut u pragu) prekidaju rad uz poruku.
- Neispravan zapis sa Kafke se preskače i broji.
- Deonice bez naziva prikazuju se pod identifikatorom deonice.
- Neaktivne Kafka particije ne smeju da zaustave watermark, pa se podešava vreme neaktivnosti.

## 7. Testiranje

- Jedinični testovi za spajanje SUMO izlaza, argumente i proveru pragova.
- Mali ručno pripremljen tok sa poznatim rezultatom i poznatim upozorenjima.
- Uporedna provera: Spark i Flink za isti ulaz i iste argumente moraju dati iste prozore, brojeve vozila, zbirove i upozorenja (uz toleranciju).

## 8. Analiza performansi

| Eksperiment | Vrednosti |
|---|---|
| Sistem | Spark Structured Streaming, Flink |
| Paralelizam | 1, 2, 4 |
| Brzina slanja | npr. 5.000, 20.000 i maksimalan broj zapisa u sekundi |
| Prozor | tumbling, sliding |

Meri se propusna moć (zapisa u sekundi), kašnjenje od slanja poslednjeg zapisa prozora do pojave rezultata, i zauzeće procesora i memorije. Testiranje se radi na računaru sa 16 logičkih jezgara i 23 GB memorije.

## 9. Plan rada

1. Mreža Novog Pazara, spisak škola i probna simulacija
2. Tri scenarija i priprema CSV datoteka
3. Kafka i producer
4. Spark aplikacija sa upozorenjima
5. Flink aplikacija i uporedna provera
6. Folium mapa i poređenje scenarija
7. Merenja, prezentacija i objavljivanje

## 10. Rizici

| Rizik | Mera |
|---|---|
| Mapa Novog Pazara u OSM-u ima greške (smerovi, veze) | pregled mreže u `netedit` alatu i ručne ispravke |
| Zatvaranje centra prekida važne veze u mreži | proveriti da sva vozila stižu do cilja; po potrebi smanjiti zonu |
| Mali grad se zaguši pri velikoj gustini | duža simulacija umesto više vozila |
| Spark i Flink različito zatvaraju prozore | ista vrednost watermark-a i uporedna provera |

## 11. Veza sa projektima 1 i 3

- **Projekat 1:** dostupnost javnih usluga u Sandžaku. Spisak škola i vrtića preuzima se istim postupkom.
- **Projekat 3:** predikcija podloge puta za Sandžak.
