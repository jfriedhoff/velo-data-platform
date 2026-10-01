# Deelfietsen – Analyse datawarehouse

## Analysevragen

- **[S1]** Hebben datumparameters (dag, week, maand) invloed op de afgelegde afstand?
- **[S1]** Heeft het weer invloed op de duur van ritten; worden er langere ritten gedaan bij aangenaam weer?
- **[S1]** Welke zipcodes hebben de meeste ritten?
- **[S1]** Welke sloten worden het meest gebruikt in de afgelopen maand?
- **[S1]** Eigen vraag: Welke stations hebben het grootste verschil tussen het aantal vertrekkende en aankomende ritten?
- **[S2]** Waar wonen de meeste klanten?
- **[S2]** Wat is het gemiddeld aantal ritten per dag van klanten die in het Velo-gebied wonen ten opzichte van klanten die daarbuiten wonen?
- **[S2]** Heeft de postcode van de klant een invloed op de afstand van de ritten?
- **[S2]** Wat is de gemiddelde snelheid voor elk type voertuig?
- **[S2]** Eigen vraag: Van welke stations vertrekken de meeste lange rondritten (zelfde start- en eindstation, duur > 30 minuten)?

## ERD

![ERD sterschema Rit](sterschema_rit.jpg)

## Bronanalyse

Dienstritten (`rides.subscriptionid` IS NULL) worden niet in het feit geladen.

Vaste rijen: `dim_lock` bevat `-1` = Geen slot; `dim_weather` bevat `-1` = Onbekend.

### fact_ride

| Column | Source | Transformation / Explanation |
|:--|:--|:--|
| ride_sk | Gegenereerd in het datawarehouse | Surrogate key |
| ride_id | `rides.rideid` | Rechtstreekse mapping |
| date_sk | `rides.starttime` → `dim_date.date_sk` | Datum van de starttijd |
| weather_sk | `rides.starttime` + postcode → weerhistoriek → `dim_weather.weather_sk` | Weersituatie van het uur waarin de rit start, voor de postcode van het startstation (`locks` → `stations.zipcode`). Type 3/4: postcode van het dichtstbijzijnde station o.b.v. `rides.startpoint`. Geen meting → `-1` |
| customer_sk | `rides.subscriptionid` → `subscriptions.userid` → `dim_customer.customer_sk` | Versie waarvoor `rides.starttime` tussen `effective_start_date` en `effective_end_date` ligt |
| vehicle_type_sk | `rides.vehicleid` → `vehicles.bikelotid` → `bikelots.biketypeid` → `dim_vehicle_type.vehicle_type_sk` | Lookup |
| start_lock_sk | `rides.startlockid` → `dim_lock.lock_sk` | NULL → `-1` (Geen slot) |
| end_lock_sk | `rides.endlockid` → `dim_lock.lock_sk` | NULL → `-1` (Geen slot) |
| duration_minutes | `rides.starttime`, `rides.endtime` | `endtime - starttime` in minuten |
| distance_km | `rides.startpoint`, `rides.endpoint` | Haversine-afstand tussen beide punten |

### dim_date

| Column | Source | SCD Type |
|:--|:--|:--|
| date_sk | Gegenereerd: `YYYYMMDD` | — |
| date | Gegenereerd voor de periode van de ritten | — |
| day_of_month | Afgeleid uit `date` | — |
| day_of_week_nr | Afgeleid uit `date` | — |
| day_of_week_name | Afgeleid uit `date` | — |
| is_weekend | Afgeleid uit `date` | — |
| week_of_year | Afgeleid uit `date` | — |
| month_nr | Afgeleid uit `date` | — |
| month_name | Afgeleid uit `date` | — |
| quarter | Afgeleid uit `date` | — |
| year | Afgeleid uit `date` | — |

### dim_weather

| Column | Source | SCD Type |
|:--|:--|:--|
| weather_sk | Gegenereerd in het datawarehouse | — |
| weather_type | Weerhistoriek: `weather[0].main` | — |

### dim_customer

| Column | Source | SCD Type |
|:--|:--|:--|
| customer_sk | Gegenereerd in het datawarehouse | — |
| customer_id | `velo_users.userid` | — |
| zipcode | `velo_users.zipcode` | 2 |
| city | `velo_users.city` | 2 |
| is_in_velo_area | `velo_users.country_code` = BE en `velo_users.zipcode` in `stations.zipcode` | 2 |
| effective_start_date | ETL: startdatum van het DWH bij de initiële lading, daarna datum van de wijziging | — |
| effective_end_date | ETL (`9999-12-31` voor de huidige versie) | — |
| is_current | ETL (`Y` / `N`) | — |

### dim_vehicle_type

| Column | Source | SCD Type |
|:--|:--|:--|
| vehicle_type_sk | Gegenereerd in het datawarehouse | — |
| vehicle_type_id | `bike_types.biketypeid` | — |
| vehicle_type_name | `bike_types.biketypedescription` | 1 |

### dim_lock

| Column | Source | SCD Type |
|:--|:--|:--|
| lock_sk | Gegenereerd in het datawarehouse | — |
| lock_id | `locks.lockid` | — |
| station_lock_nr | `locks.stationlocknr` | 1 |
| station_nr | `locks.stationid` → `stations.stationnr` | 1 |
| station_type | `locks.stationid` → `stations.type` | 1 |
| street | `locks.stationid` → `stations.street` | 1 |
| number | `locks.stationid` → `stations.number` | 1 |
| zipcode | `locks.stationid` → `stations.zipcode` | 1 |
| district | `locks.stationid` → `stations.district` | 1 |

### Joins

**Bron (operationele database en weerbron)**

| Doel | Join | Type | Reden |
|:--|:--|:--|:--|
| Klant van een rit | `rides.subscriptionid = subscriptions.subscriptionid` | INNER | Filtert dienstritten (geen subscription) bewust weg |
| | `subscriptions.userid = velo_users.userid` | INNER | Elke subscription hoort bij één user |
| Voertuigtype van een rit | `rides.vehicleid = vehicles.vehicleid` | INNER | Elke rit heeft een voertuig |
| | `vehicles.bikelotid = bikelots.bikelotid` | INNER | Elk voertuig hoort bij één lot |
| | `bikelots.biketypeid = bike_types.biketypeid` | INNER | Elk lot heeft één type |
| Startslot van een rit | `rides.startlockid = locks.lockid` | LEFT | Ritten van type 3/4 hebben geen slot; INNER zou ze laten wegvallen |
| Eindslot van een rit | `rides.endlockid = locks.lockid` (tweede alias) | LEFT | Idem |
| Station van een slot | `locks.stationid = stations.stationid` | INNER | Elk slot hoort bij één station |
| Weer van een rit | `date_trunc('hour', rides.starttime) = weer.tijdstip` en `stations.zipcode = weer.postcode` | LEFT | Ontbrekende meting → `-1` (Onbekend) |
| Velo-gebied van een klant | `velo_users.zipcode IN (SELECT DISTINCT stations.zipcode)` | Semi-join | Enkel nagaan of de postcode voorkomt |

**Datawarehouse (lookups van surrogate keys voor `fact_ride`)**

| FK | Join | Opmerking |
|:--|:--|:--|
| date_sk | `CAST(rides.starttime AS DATE) = dim_date.date` | |
| weather_sk | `weer.weersituatie = dim_weather.weather_type` | |
| customer_sk | `velo_users.userid = dim_customer.customer_id` en `rides.starttime` tussen `effective_start_date` en `effective_end_date` | SCD2: koppelt aan de versie die geldig was bij de rit |
| vehicle_type_sk | `bike_types.biketypeid = dim_vehicle_type.vehicle_type_id` | |
| start_lock_sk | `rides.startlockid = dim_lock.lock_id` | Geen match → `-1` (Geen slot) |
| end_lock_sk | `rides.endlockid = dim_lock.lock_id` | Geen match → `-1` (Geen slot) |

## Ontbrekende of onduidelijke bronmappings

- **Afstand:** er zijn geen routegegevens; `distance_km` is de hemelsbrede afstand tussen start- en eindpunt. De volgorde van lengte- en breedtegraad in `point` moet gecontroleerd worden.
- **Weer:** de weersituatie wordt elk uur per relevante postcode opgehaald. Een rit krijgt de weersituatie van het uur waarin hij start, voor de postcode van het startstation. Ritten van type 3/4 hebben geen station; zij krijgen de postcode van het dichtstbijzijnde station (`stations.gpscoord`). De exacte velden van de weerbron zijn nog te verifiëren.
- **Ritten zonder slot (type 3/4):** gekoppeld aan de rij `-1` "Geen slot" in `dim_lock`; ze hebben geen stationspostcode.
- **Dienstritten:** geen klant gekoppeld (`subscriptionid` IS NULL); ze horen niet in dit feit en worden niet geladen.
- **Klanthistoriek:** de bron bewaart geen adreshistoriek. De initiële lading bevat de huidige situatie; latere adreswijzigingen leveren een nieuwe rij op. Test: een adres wijzigen en een rit in de toekomst plaatsen, zodat die aan de nieuwe versie gekoppeld wordt.
- **Velo-gebied:** niet aanwezig in de bron; afgeleid uit de postcodes van de stations.
- **Eigen vraag S1:** Voor de eigen vraag S1 tellen enkel ritten met een start- én eindslot; ritten op slot -1 worden uitgesloten.
