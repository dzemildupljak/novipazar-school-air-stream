# Projekat 2: Analiza saobraćaja i zagađenja u Novom Pazaru u realnom vremenu

Sistemi za obradu i analizu velikih podataka, 2025/26. Predlog dizajna, 9. decembar 2026.

Student: Džemil Dupljak

## 1. Cilj

Simulirati saobraćaj u Novom Pazaru pomoću SUMO simulatora, slati podatke o vozilima na Apache Kafka i obrađivati ih u realnom vremenu na dva načina, pomoću Spark Structured Streaming i Apache Flink, a zatim uporediti njihove performanse.

Aplikacije odgovaraju na dva pitanja, po vremenskim prozorima:

- Kako se menja zagađenje (CO2, CO, HC, NOx, PMx) i buka u okolini izabranih objekata?
- Koje ulice i oblasti imaju najviše vozila?

## 2. Podaci

### 2.1 Simulacija

Mreža puteva preuzima se iz OpenStreetMap-a i pretvara u SUMO mrežu alatom `netconvert`, uz zadržavanje naziva ulica. Saobraćajna potražnja generiše se alatom `randomTrips.py`, sa jutarnjim i popodnevnim špicem. Vozila su automobili, autobusi i kamioni.

Dva scenarija:

- **običan radni dan**
- **letnji dan**, sa povećanim saobraćajem zbog dolaska dijaspore

Simulacija daje `emission-output` i `fcd-output`, sa korakom od jedne sekunde. Cilj je oko 1 GB podataka, što je po proceni oko 7 miliona zapisa. Trajanje simulacije i gustina saobraćaja podešavaju se dok se ta veličina ne dostigne.

Saobraćaj je **sintetički**. Rezultati pokazuju rad sistema, a ne stvarno stanje u gradu.

### 2.2 Zapis o vozilu

Dva izlaza spajaju se po vremenu i identifikatoru vozila u jednu CSV datoteku.

| Polje | Opis |
|---|---|
| `time` | vreme simulacije pretvoreno u datum i sat |
| `vehicle_id`, `vehicle_type` | vozilo |
| `lat`, `lon` | položaj |
| `speed` | brzina (m/s) |
| `edge_id`, `street` | deonica i naziv ulice |
| `co2`, `co`, `hc`, `nox`, `pmx` | emisija (mg/s) |
| `noise` | buka (dB) |

### 2.3 Prostorni entiteti

Iz OpenStreetMap-a se preuzimaju naziv, tip i položaj za: centar grada, Altun-alem džamiju, gradski park, Državni univerzitet, Internacionalni univerzitet, autobusku stanicu i mostove preko Raške. Čuvaju se u GeoJSON datoteci. Spisak se potvrđuje prema onome što postoji na mapi.

## 3. Arhitektura

```
 SUMO --> XML --> priprema --> CSV
                                |
                           [producer]
                                |
                     Kafka: vehicle-data
                        |               |
        Spark Structured Streaming     Apache Flink
                        |               |
              Kafka: results-spark    results-flink
                                |
                     [consumer + Folium] --> mapa (HTML)
```

Sve komponente pokreću se kao Docker kontejneri. Spark i Flink klaster ne rade istovremeno, da merenja ne bi uticala jedno na drugo.

### Komponente

| Komponenta | Zadatak |
|---|---|
| `simulation/` | mreža, potražnja, pokretanje SUMO-a, spajanje izlaza |
| `producer/` | čita CSV slog po slog i šalje na Kafka, sa podesivom brzinom reprodukcije |
| `spark_app/` | PySpark Structured Streaming aplikacija |
| `flink_app/` | PyFlink aplikacija (Table API / SQL) |
| `map/` | čita rezultate i pravi Folium mapu |
| `benchmark/` | merenja i grafikoni |

PyFlink Table API i Spark DataFrame API izvršavaju se unutar JVM-a, bez Python funkcija po zapisu. Zato je poređenje ravnopravno, a obe aplikacije su na istom jeziku.

## 4. Obrada tokova

### 4.1 Ulazni argumenti

| Argument | Značenje |
|---|---|
| `--window-type` | `tumbling` ili `sliding` |
| `--window-size` | dužina prozora u sekundama |
| `--slide` | korak za `sliding` prozor |
| `--attributes` | npr. `co2,nox,noise` |
| `--radius-m` | poluprečnik oko objekta, podrazumevano 100 m |

```bash
spark-submit app.py --window-type sliding --window-size 300 --slide 60 \
  --attributes co2,nox,noise --radius-m 100
```

### 4.2 Rezultati po prozoru

**Zagađenje po objektu:** zbir emisije (mg) i prosečna vrednost po zapisu za svaki izabrani gas. Buka se ne sabira i ne usrednjava direktno, jer je decibel logaritamska jedinica. Računa se energetski prosek: `10 * log10(avg(10^(L/10)))`.

**Saobraćaj po ulici i po objektu:** broj **različitih** vozila. Brojanje zapisa bi isto vozilo brojalo svake sekunde.

Rezultati se šalju na Kafka kao JSON: vrsta rezultata, početak i kraj prozora, naziv objekta ili ulice, položaj i vrednosti.

### 4.3 Vreme i prozori

Prozori se računaju prema vremenu događaja (vreme iz simulacije), uz watermark za zakasnele zapise. Rezultat prozora šalje se kada se prozor zatvori. Producer na kraju šalje završni zapis sa kasnijim vremenom, da bi se zatvorili i poslednji prozori.

Prostorno spajanje je spajanje toka sa malom statičkom tabelom objekata, uz haversine udaljenost.

## 5. Obrada grešaka

- Neispravni argumenti (npr. `--slide` veći od prozora) prekidaju rad uz poruku.
- Neispravan zapis sa Kafke se preskače i broji.
- Deonice bez naziva prikazuju se pod identifikatorom deonice.
- Neaktivne Kafka particije ne smeju da zaustave watermark, pa se podešava vreme neaktivnosti.

## 6. Testiranje

- Jedinični testovi za spajanje SUMO izlaza i za argumente.
- Mali ručno pripremljen tok sa poznatim rezultatom.
- Uporedna provera: Spark i Flink za isti ulaz i iste argumente moraju dati iste prozore, brojeve vozila i zbirove (uz toleranciju).

## 7. Analiza performansi

| Eksperiment | Vrednosti |
|---|---|
| Sistem | Spark Structured Streaming, Flink |
| Paralelizam | 1, 2, 4 |
| Brzina slanja | npr. 5.000, 20.000 i maksimalan broj zapisa u sekundi |
| Prozor | tumbling, sliding |

Meri se propusna moć (zapisa u sekundi), kašnjenje od slanja poslednjeg zapisa prozora do pojave rezultata, i zauzeće procesora i memorije. Testiranje se radi na računaru sa 16 logičkih jezgara i 23 GB memorije.

## 8. Plan rada

1. Mreža Novog Pazara i probna simulacija, provera na mapi
2. Puna simulacija i priprema CSV datoteke
3. Kafka i producer
4. Spark aplikacija
5. Flink aplikacija i uporedna provera
6. Folium mapa
7. Merenja, prezentacija i objavljivanje

## 9. Rizici

| Rizik | Mera |
|---|---|
| Mapa Novog Pazara u OSM-u ima greške (smerovi, veze) | pregled mreže u `netedit` alatu i ručne ispravke |
| Mali grad se zaguši pri velikoj gustini | duža simulacija umesto više vozila |
| Spark i Flink različito zatvaraju prozore | ista vrednost watermark-a i uporedna provera |
| Memorija pri brojanju različitih vozila u dugim prozorima | ograničiti dužinu prozora i pratiti stanje |

## 10. Veza sa projektima 1 i 3

Projekat 1 analizira OSM podatke Srbije i Novog Pazara, a Projekat 3 predviđa ograničenje brzine i tip puta. Predviđena ograničenja iz Projekta 3 mogu se kasnije ubaciti u SUMO mrežu za puteve koji ih nemaju.
