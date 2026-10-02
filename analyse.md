# Deelfietsen – Analyse datawarehouse

## Inhoudstafel
 
- [1. Analysevragen](#1-analysevragen)
  - [1.1. Definities](#11-definities)
- [2. Analyse van het datawarehouse](#2-analyse-van-het-datawarehouse)
  - [2.1. ERD](#21-erd)
  - [2.2. Bronanalyse](#22-bronanalyse)
    - [2.2.1. fact_ride](#221-fact_ride)
    - [2.2.2. dim_date](#222-dim_date)
    - [2.2.3. dim_weather](#223-dim_weather)
    - [2.2.4. dim_customer](#224-dim_customer)
    - [2.2.5. dim_vehicle_type](#225-dim_vehicle_type)
    - [2.2.6. dim_lock](#226-dim_lock)
    - [2.2.7. Joins](#227-joins)
  - [2.3. Ontbrekende of onduidelijke bronmappings](#23-ontbrekende-of-onduidelijke-bronmappings)
  - [2.4. Opvallende patronen in de testdata](#24-opvallende-patronen-in-de-testdata)

## 1. Analysevragen

- **[S1]** Hebben datumparameters (dag, week, maand) invloed op de afgelegde afstand?
- **[S1]** Heeft het weer invloed op de duur van ritten; worden er langere ritten gedaan bij aangenaam weer?
- **[S1]** Welke zipcodes hebben de meeste ritten?
- **[S1]** Welke sloten worden het meest gebruikt in de afgelopen maand?
- **[S1]** Eigen vraag: Welke stations hebben het grootste verschil tussen het aantal vertrekkende en aankomende ritten?
- **[S2]** Waar wonen de meeste klanten?
- **[S2]** Wat is het gemiddeld aantal ritten per dag van klanten die in het Velo-gebied wonen ten opzichte van klanten die daarbuiten wonen?
- **[S2]** Heeft de postcode van de klant een invloed op de afstand van de ritten?
- **[S2]** Wat is de gemiddelde snelheid voor elk type voertuig?
- **[S2]** Eigen vraag: Hoe evolueert het aantal ritten van een klant in de maanden na zijn eerste rit, en neemt het gebruik geleidelijk af vóór een klant stopt?

### 1.1. Definities

**Definitie: Aangenaam weer:** `is_pleasant = 'Y'` voor de weersituaties "Zonnig" en "Licht bewolkt"; alle andere situaties (bewolkt, regen, onweer, sneeuw, mist) zijn niet aangenaam. Aanname: de weerapplicatie levert deze weersituaties; de lijst wordt aangepast zodra de effectieve waarden gekend zijn.

**Definitie: Afgelopen maand:** een voortschrijdende maand tot de referentiedatum (`full_date >= referentiedatum - 1 maand`), geen vorige kalendermaand. De referentiedatum is een parameter: standaard `CURRENT_DATE`; bij een historische dataset de datum van de laatste rit. Omdat een slot slijt bij zowel het nemen als het terugbrengen van een voertuig, tellen we start- én eindsloten.

**Definitie: Geldige rit:** een klantrit met een duur > 0. Ongeldige ritten worden wel geladen, maar uitgesloten uit alle analyses. Voor analyses over afstand en snelheid tellen bovendien enkel ritten met `distance_km` > 0: bij een rondrit (zelfde start- en eindpunt) zegt de hemelsbrede afstand niets over de gereden afstand.

**Definitie: Gemiddeld aantal ritten per dag:** per groep (in/buiten Velo-gebied) het totaal aantal ritten ÷ het aantal dagen tussen de eerste en de laatste geldige rit. We vergelijken de groepen, niet individuele klanten. De groep van een rit volgt uit de klantversie die geldig was bij de rit.

**Definitie: Gemiddelde snelheid:** `SUM(distance_km) / SUM(duration_minutes / 60)` per voertuigtype, over geldige ritten met `distance_km` > 0.

**Definitie: Gestopte klant:** een klant van wie de laatste geldige rit vóór de referentiedatum − 6 maanden valt (zie "Afgelopen maand" voor de referentiedatum). Een expliciete opzegging bestaat niet in de bron.

**Definitie: Klantmaand:** het aantal maanden sinds de eerste geldige rit van de klant (maand 0 = maand van de eerste rit). Er wordt gegroepeerd op `customer_id`, niet `customer_sk`, zodat SCD2-versies samen tellen.

**Definitie: Zipcode van een rit:** de postcode van het startstation (`start_lock_sk` → `dim_lock.zipcode`). Ritten zonder station (Step, Scooter) tellen niet mee.

## 2. Analyse van het datawarehouse

### 2.1. ERD

**Granulariteit:** één rij in `fact_ride` per klantrit; dienstritten zijn uitgesloten.

![ERD sterschema Rit](sterschema_rit.jpg)

### 2.2. Bronanalyse

Dienstritten (`rides.subscriptionid` IS NULL) worden niet in het feit geladen.

Vaste rijen: `dim_lock` bevat `-1` = Geen slot; `dim_weather` bevat `-1` = Onbekend.

#### 2.2.1. fact_ride

| Column | Source | Transformation / Explanation |
|:--|:--|:--|
| ride_sk | Gegenereerd in het datawarehouse | Surrogate key |
| ride_id | `rides.rideid` | Rechtstreekse mapping |
| date_sk | `rides.starttime` → `dim_date.date_sk` | Datum van de starttijd |
| weather_sk | `rides.starttime` + postcode → weerhistoriek → `dim_weather.weather_sk` | Weersituatie van het uur waarin de rit start, voor de postcode van het startstation. Step en Scooter: postcode van het dichtstbijzijnde station o.b.v. `rides.startpoint`. Geen meting → `-1` |
| customer_sk | `rides.subscriptionid` → `subscriptions.userid` → `dim_customer.customer_sk` | Versie waarvoor `starttime >= effective_start_date` en `starttime < effective_end_date` |
| vehicle_type_sk | `rides.vehicleid` → `vehicles.bikelotid` → `bikelots.biketypeid` → `dim_vehicle_type.vehicle_type_sk` | Lookup |
| start_lock_sk | `rides.startlockid` → `dim_lock.lock_sk` | NULL → `-1` (Geen slot) |
| end_lock_sk | `rides.endlockid` → `dim_lock.lock_sk` | NULL → `-1` (Geen slot) |
| duration_minutes | `rides.starttime`, `rides.endtime` | `endtime - starttime` in minuten |
| distance_km | `rides.startpoint`, `rides.endpoint` | Haversine-afstand tussen beide punten; `point` bevat (breedtegraad, lengtegraad), zelfde volgorde als `stations.gpscoord` |

#### 2.2.2. dim_date

| Column | Source | SCD Type |
|:--|:--|:--|
| date_sk | Gegenereerd: `YYYYMMDD` | — |
| full_date | Gegenereerd voor elke dag van de eerste t.e.m. de laatste klantrit (ook ongeldige ritten, zodat elke rit een datum vindt); uitgebreid bij elke laadronde | — |
| day_of_week_nr | Afgeleid uit `full_date` (sortering) | — |
| day_of_week_name | Afgeleid uit `full_date` | — |
| week_of_year | Afgeleid uit `full_date` | — |
| month_nr | Afgeleid uit `full_date` (sortering) | — |
| month_name | Afgeleid uit `full_date` | — |
| year | Afgeleid uit `full_date` | — |

#### 2.2.3. dim_weather

| Column | Source | SCD Type |
|:--|:--|:--|
| weather_sk | Gegenereerd in het datawarehouse | — |
| weather_type | Interne weerapplicatie (uurlijkse API-meting per postcode): weersituatie | — |
| is_pleasant | Afgeleid uit `weather_type`: `Y` voor "Zonnig" en "Licht bewolkt", anders `N` | — |

#### 2.2.4. dim_customer

| Column | Source | SCD Type |
|:--|:--|:--|
| customer_sk | Gegenereerd in het datawarehouse | — |
| customer_id | `velo_users.userid` | — |
| zipcode | `velo_users.zipcode` | 2 |
| city | `velo_users.city` | 2 |
| is_in_velo_area | `velo_users.country_code` = BE en `velo_users.zipcode` in `stations.zipcode` | 2 |
| effective_start_date | ETL: eerste versie `1900-01-01`; latere versies de datum van de wijziging | — |
| effective_end_date | ETL: `effective_start_date` van de volgende versie; huidige versie `9999-12-31` | — |
| is_current | ETL (`Y` / `N`) | — |

#### 2.2.5. dim_vehicle_type

| Column | Source | SCD Type |
|:--|:--|:--|
| vehicle_type_sk | Gegenereerd in het datawarehouse | — |
| vehicle_type_id | `bike_types.biketypeid` | — |
| vehicle_type_name | `bike_types.biketypedescription` | 1 |

#### 2.2.6. dim_lock

| Column          | Source | SCD Type |
|:----------------|:--|:--|
| lock_sk         | Gegenereerd in het datawarehouse | — |
| lock_id         | `locks.lockid` | — |
| station_lock_nr | `locks.stationlocknr` | 1 |
| station_nr      | `locks.stationid` → `stations.stationnr` | 1 |
| street          | `locks.stationid` → `stations.street` | 1 |
| house_number    | `locks.stationid` → `stations.number` | 1 |
| zipcode         | `locks.stationid` → `stations.zipcode` | 1 |
| district        | `locks.stationid` → `stations.district` | 1 |

`district` wordt naast `zipcode` getoond als leesbaar label in rapporten (vb. "2100 – Deurne" i.p.v. enkel "2100"), net zoals `city` in `dim_customer` en `month_name` in `dim_date`.

`street` en `house_number` worden opgenomen zodat een technieker bij de vraag naar de meest gebruikte sloten het station kan terugvinden voor preventief onderhoud (vb. "Slot 7, station 042 – Meir 50, 2000 Antwerpen").

#### 2.2.7. Joins

**Bron (operationele database en weerbron)**

| Doel | Join                                                                                                                                                                    | Type | Reden |
|:--|:------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:--|:--|
| Klant van een rit | `rides.subscriptionid = subscriptions.subscriptionid`                                                                                                                   | INNER | Filtert dienstritten (geen subscription) bewust weg |
| | `subscriptions.userid = velo_users.userid`                                                                                                                              | INNER | Elke subscription hoort bij één user |
| Voertuigtype van een rit | `rides.vehicleid = vehicles.vehicleid`                                                                                                                                  | INNER | Elke rit heeft een voertuig |
| | `vehicles.bikelotid = bikelots.bikelotid`                                                                                                                               | INNER | Elk voertuig hoort bij één lot |
| | `bikelots.biketypeid = bike_types.biketypeid`                                                                                                                           | INNER | Elk lot heeft één type |
| Startslot van een rit | `rides.startlockid = locks.lockid`                                                                                                                                      | LEFT | Step en Scooter hebben geen slot; INNER zou die ritten laten wegvallen |
| Eindslot van een rit | `rides.endlockid = locks.lockid` (tweede alias)                                                                                                                         | LEFT | Idem |
| Station van een slot | `locks.stationid = stations.stationid` | INNER bij opbouw `dim_lock`; LEFT in de ritquery | Elk slot hoort bij één station. In de ritquery (postcode voor het weer) volgt deze join op de LEFT join naar `locks`; een INNER join zou Step en Scooter alsnog laten wegvallen |
| Weer van een rit | `date_trunc('hour', rides.starttime)` = tijdstip van de meting en `stations.zipcode` (Step/Scooter: postcode van het dichtstbijzijnde station) = postcode van de meting | LEFT | Ontbrekende meting → `-1` (Onbekend) |
| Velo-gebied van een klant | `velo_users.country_code = 'BE' AND velo_users.zipcode IN (SELECT DISTINCT stations.zipcode)` | Semi-join | Enkel nagaan of de postcode voorkomt; de landcode voorkomt dat een buitenlandse postcode toevallig matcht |

**Datawarehouse (lookups van surrogate keys voor `fact_ride`)**

| FK | Join | Opmerking |
|:--|:--|:--|
| date_sk | `CAST(rides.starttime AS DATE) = dim_date.full_date` | |
| weather_sk | weersituatie van de meting `= dim_weather.weather_type` | |
| customer_sk | `velo_users.userid = dim_customer.customer_id` en `rides.starttime >= effective_start_date` en `rides.starttime < effective_end_date` | Halfopen interval: elke rit valt in precies één versie |
| vehicle_type_sk | `bike_types.biketypeid = dim_vehicle_type.vehicle_type_id` | |
| start_lock_sk | `rides.startlockid = dim_lock.lock_id` | Geen match → `-1` (Geen slot) |
| end_lock_sk | `rides.endlockid = dim_lock.lock_id` | Geen match → `-1` (Geen slot) |

### 2.3. Ontbrekende of onduidelijke bronmappings

Bevestigd door de klant (JVO): SCD2-aanpak klanten, definitie Velo-gebied, haversine, uitsluiten dienstritten, 'Geen slot'-rij, weerbron

- **Afstand:** er zijn geen routegegevens; `distance_km` is de hemelsbrede afstand tussen start- en eindpunt.
- **Weer:** de interne weerapplicatie haalt elk uur via een API de weersituatie op voor elke relevante postcode. Een rit krijgt de weersituatie van het uur waarin hij start, voor de postcode van het startstation. Step en Scooter hebben geen station; zij krijgen de postcode van het dichtstbijzijnde station (`stations.gpscoord`). Geen meting → `-1` (Onbekend). 
- **Ritten zonder slot:** Step en Scooter (type 3/4) hebben nooit een start- of eindslot; ze worden gekoppeld aan de rij `-1` "Geen slot" in `dim_lock`. Klantritten met een fiets hebben altijd een start- en eindslot. Ritten zonder startslot hebben geen stationspostcode en tellen daardoor niet mee in de vraag naar zipcodes met de meeste ritten.
- **Dienstritten:** geen klant gekoppeld (`subscriptionid` IS NULL); ze horen niet in dit feit en worden niet geladen. Hun slijtage op sloten telt daardoor niet mee voor preventief onderhoud.
- **Afgelopen maand:** de testdata eindigt op 2023-09-15; met `CURRENT_DATE` als referentiedatum is het resultaat leeg. Voor de testdata wordt de datum van de laatste rit als referentiedatum gebruikt.
- **Eén stad:** de ster bevat enkel data van één stad, maar dat kan in de bron niet afgedwongen worden: `stations.cityid` is leeg (NULL) voor alle 301 stations, en `Vehicles.CityId` staat in het domeinmodel maar ontbreekt in de database. We gaan ervan uit dat de testdata (extract uit Velo Antwerpen) volledig tot één stad behoort; er wordt in de ETL niet op stad gefilterd.
- **Klanthistoriek:** de bron bewaart geen adreshistoriek. De eerste versie bevat de huidige situatie en is geldig vanaf `1900-01-01`, zodat ook historische ritten een versie vinden. Latere adreswijzigingen leveren een nieuwe rij op. Test: een adres wijzigen en een rit in de toekomst plaatsen, zodat die aan de nieuwe versie gekoppeld wordt.
- **Velo-gebied:** niet aanwezig in de bron; afgeleid uit de postcodes van de stations. Het Velo-gebied wordt bij elke laadronde herberekend: opent er een station in een nieuwe postcode, dan krijgen de klanten met die postcode een nieuwe versie, ook al wijzigt hun eigen record niet. Omdat `stations` geen openingsdatum bevat, start die versie op de datum van de laadronde.
- **Eigen vraag S1:** Voor de eigen vraag S1 tellen enkel ritten met een start- én eindslot; ritten op slot -1 worden uitgesloten.


### 2.4. Opvallende patronen in de testdata

- 199.954 klantritten starten en eindigen op hetzelfde punt. Bij fietsen (199.937) is dat telkens hetzelfde station met een duur van 0 seconden of minder: geen echte rondritten, maar vermoedelijk geannuleerde ontleningen. Die fietsritten zijn ongeldig (zie "Geldige rit"). De overige 17 (Step en Scooter) hebben afstand 0 en tellen niet mee voor afstand en snelheid.
- 2.960 ritten met een fiets of e-bike hebben geen eindslot; het zijn allemaal dienstritten, die niet in het feit geladen worden.
- 13 klantritten eindigen vóór ze starten; het zijn de enige ritten uit 2015, met een vermoedelijk foutieve starttijd. Ze zijn ongeldig (zie "Geldige rit"). De geldige ritten lopen van 2019-09-21 tot 2023-09-15.