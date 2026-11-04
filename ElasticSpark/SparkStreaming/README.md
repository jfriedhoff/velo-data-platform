# S2 – MovingSense met Spark Structured Streaming

Generator → Kafka (topic `movingsense`) → **Spark Structured Streaming** (`S2_01`) → **Delta-tabel** `movingsense_zone_avg` → **heatmap** (`S2_02`, folium).

## Inhoudstafel

- [Opstarten](#opstarten)
- [S2_01: windowed aggregation](#s2_01-windowed-aggregation)
  - [Config](#config)
  - [EXTRACT: Kafka lezen](#extract-kafka-lezen)
  - [TRANSFORM: bericht, zone, window, watermark](#transform-bericht-zone-window-watermark)
  - [LOAD: Delta](#load-delta)
  - [Wanneer staat een window in Delta?](#wanneer-staat-een-window-in-delta)
  - [Watermarktest (`watermark_test = True`)](#watermarktest-watermark_test-true)
- [S2_02: heatmap](#s2_02-heatmap)
  - [Periode](#periode)
  - [Kaart](#kaart)
- [Resultaten](#resultaten)
  - [Instellingen van de opdracht: 500 fietsen, 1 meting per minuut](#instellingen-van-de-opdracht-500-fietsen-1-meting-per-minuut)
  - [Demorun: 10 000 fietsen, 3 metingen per minuut](#demorun-10-000-fietsen-3-metingen-per-minuut)

| Bestand | Inhoud |
|---|---|
| `S2_01_WINDOWED_AGGREGATION.ipynb` | Streamingjob: gemiddelde per zone, grootheid en tumbling window van 5 minuten, watermark van 3 minuten, definitieve resultaten naar Delta |
| `S2_02_HEATMAP.ipynb` | Leest de Delta-tabel en toont per grootheid een heatmap op een kaart |
| `S2_03_VACUUM.ipynb` | Verwijdert de bestanden die de Delta-tabel niet meer gebruikt (zie [LOAD: Delta](#load-delta)) |

Opslag (relatief t.o.v. de repo-root):

| Pad | Inhoud |
|---|---|
| `spark-warehouse/movingsense_zone_avg` | De Delta-tabel |
| `spark-warehouse/_checkpoints/movingsense_zone_avg` | Checkpoint van de streamingjob: Kafka-offsets en de state van de open windows |

## Opstarten

1. Kafka draait (`ElasticSpark/ELK/README.md`, stap 1) en de `sparkjupyter`-container draait (`DockerSetup/deployDataArchitecture.sh`). Beide zitten in het Docker-netwerk `datacomponents`, dus Spark bereikt Kafka als `kafka:9092`.
2. `folium` staat in `DockerSetup/pysparkjupyter/Dockerfile`. Bouw de container opnieuw, of eenmalig: `docker exec sparkjupyter pip install folium`.
3. Optioneel opnieuw beginnen: `ElasticSpark/reset.sh` (generator en streamingquery eerst stoppen).
4. Start de generator (`ElasticSpark/generator/README.md`).
5. Voer `S2_01_WINDOWED_AGGREGATION` uit tot en met de cel `#LOAD`. De query blijft daarna op de achtergrond draaien. Status: de voorlaatste cel (`stream.isActive`, `stream.lastProgress`). Stoppen: `stream.stop()` in die cel.
6. Na ten minste ≈ 10 minuten (zie [Wanneer staat een window in Delta?](#wanneer-staat-een-window-in-delta)): voer `S2_02_HEATMAP` uit in een tweede notebook.

## S2_01: windowed aggregation

### Config

| Parameter | Waarde | Waarom |
|---|---|---|
| `zone_decimals` | 4 | Zone ≈ 11 m × 7 m ≈ 78 m², binnen 10–100 m² (docent, `questions.md` Ronde 6) |
| `window_minutes` | 5 | Tumbling window van 5 minuten (opdracht) |
| `watermark_minutes` | 3 | Toegelaten vertraging (opdracht). Korter maken om sneller te testen |
| `trigger_seconds` | 30 | Elke 30 s een micro-batch. Duidelijk korter dan de watermark: de watermark schuift alleen tussen batches op, dus met korte batches blijft ze effectief 3 minuten. Een window is pas na ≈ 8 minuten (window + watermark) definitief, 30 s voegt daar weinig aan toe. Zonder trigger start Spark een nieuwe batch zodra er berichten zijn, live om de paar seconden met maar een handvol rijen. Elke batch kost vast werk: offsets en commit in de checkpoint, een nieuwe state-versie in RocksDB, Kafka bevragen. Met 30 s blijft dat beperkt tot 2 batches per minuut. Op het aantal databestanden in Delta heeft de trigger geen invloed: in append mode schrijft een batch enkel rijen als de watermark een window sluit, dus één keer per 5 minuten. Wel maakt elke batch, ook een lege, een commit in de Delta-log (`_delta_log`). Met 30 s zijn dat er 2 per minuut, zonder trigger één per batch |
| `max_offsets_per_trigger` | 3 000 000 | Vangnet tegen extreem grote batches. Spark verdeelt dit aantal over de Kafka-partities op basis van offsets, niet van tijd. Aan een batchgrens kunnen de partities dus minuten uit elkaar liggen in `tijdstip`. De watermark volgt de partitie die het verst staat, waardoor rijen van de tragere partities wegvallen en hun windows onvolledig in Delta komen. Daarom staat de grens zo hoog dat een normale backfill (7 dagen met 500 fietsen ≈ 1,9 miljoen berichten) in één batch past. Met de standaard state store en 1g gaf 2 000 000 een `OutOfMemoryError`, daarom staat de state in RocksDB (zie onder de tabel). Live komen er zelfs met 20 000 fietsen maar ≈ 9 000 berichten per 30 s binnen |
| `kafka_min_partitions` | 3 | Minimum aantal leestaken per batch. Standaard leest Spark met één taak per Kafka-partitie (3), dus 3 heeft geen effect. Een hogere waarde splitst de offsetbereiken van een partitie over meerdere taken: nuttig bij meer cores dan Kafka-partities of bij een grote backfill-batch. Dit staat los van `shuffle_partitions`, dat het aantal taken na de `groupBy` bepaalt. Let op: als een Kafka-partitie over meerdere taken verdeeld wordt, kan een zone in meerdere taken terechtkomen, en verkleint de partiële aggregatie de shuffle minder |
| `shuffle_partitions` | 3 | Aantal partities na de `groupBy`. De standaard (200) is veel te veel voor één lokale machine. Ligt vast in de checkpoint: een nieuwe waarde werkt pas na `reset.sh` (of na het verwijderen van de checkpoint) |
| `driver_memory` | `1g` | Werkt alleen als de JVM nog niet draait: na een wijziging de kernel herstarten |

**State store: RocksDB** (`spark.sql.streaming.stateStore.providerClass`, ingesteld bij het starten van de cluster). De state van de open windows staat op schijf in plaats van op de JVM-heap, zodat ze niet meer binnen `driver_memory` hoeft te passen. Ligt vast in de checkpoint: een wijziging werkt pas na `reset.sh` (of na het verwijderen van de checkpoint).

`debug_mode` en `watermark_test` staan op `False`. De `#DEBUG_CODE`-cellen schrijven naar een tijdelijke memory-sink en stoppen die weer, zodat ze de eigenlijke query niet beïnvloeden.

### EXTRACT: Kafka lezen

- `readStream.format("kafka")` op topic `movingsense`.
- `startingOffsets = earliest`: bij de eerste start leest Spark ook de historiek die al op het topic staat. Daarna gaat hij verder vanaf de offsets in de checkpoint.
- Spark bewaart zijn offsets zelf in de checkpoint, niet in een Kafka consumer group. Logstash (S1) heeft zijn eigen consumer group. Beide krijgen dus alle berichten.
- `failOnDataLoss = false`: na `reset.sh` of door retention kunnen offsets verdwijnen. Spark gaat dan verder in plaats van te stoppen.

### TRANSFORM: bericht, zone, window, watermark

**Vast schema.** De JSON-waarde wordt geparst met `from_json` en een vast `StructType` (`tijdstip` als `Timestamp`, `locatie.lat`/`lon` als `Double`, `grootheid` als `String`, `meetwaarde` als `Double`). Een stream kan zijn schema niet zelf afleiden. Een bericht dat niet past, geeft `null`-velden in plaats van een fout. De Kafka-sleutel (`zone_key`), `partition` en `kafka_time` worden meegenomen om te debuggen.

**Zone.** `round(lat, 4)` en `round(lon, 4)`. Spark rondt half-up af. De generator rekent de Kafka-sleutel op dezelfde manier uit, zodat sleutel en zone altijd overeenkomen.

**Tumbling window op event time.** `window("tijdstip", "5 minutes")` groepeert op het tijdstip van de meting, niet op het moment dat Kafka het bericht ontving. Een LoRa-bericht dat te laat binnenkomt, valt zo toch in het window van zijn meting. Tumbling: windows van 5 minuten die niet overlappen (`12:00–12:05`, `12:05–12:10`, ...), elke meting telt in precies één window.

**Watermark van 3 minuten.** `withWatermark("tijdstip", "3 minutes")`:

- Spark houdt het grootste `tijdstip` bij dat hij al gezien heeft. Watermark = dat tijdstip − 3 minuten.
- Een window is gesloten zodra de watermark voorbij het einde van het window is. Het window `12:00–12:05` sluit dus wanneer er een meting met `tijdstip` ≥ 12:08 binnenkomt.
- Een bericht voor een window dat al gesloten is, wordt genegeerd (`numRowsDroppedByWatermark` per batch, in `stream.lastProgress` voor de laatste batch en in `stream.recentProgress` voor de recente batches). Een bericht dat te laat is maar voor een window dat nog open is, telt nog mee.
- De state van gesloten windows wordt verwijderd. Zonder watermark zou Spark de state van alle windows voor altijd bijhouden.
- De generator stuurt 3 % van de berichten 1 tot 6 minuten te laat. Een deel valt binnen de watermark, een deel niet.

**Aggregatie.** Per window, `grootheid`, `zone_lat`, `zone_lon`: `avg(meetwaarde)` en `count(*)`. Het aantal metingen (`n_readings`) is nodig in `S2_02` om windows correct samen te voegen, en toont op hoeveel metingen een gemiddelde steunt.

### LOAD: Delta

- `writeStream.format("delta")` met **output mode `append`**. Bij een aggregatie met watermark schrijft append een window pas weg als het gesloten is, en daarna nooit meer opnieuw. Alles wat in Delta staat is dus definitief (opdracht: "resultaten die definitief zijn"). `update` zou tussenresultaten schrijven die later nog veranderen, en wordt door de Delta-sink ook niet ondersteund (enkel `append` en `complete`; updates kunnen alleen via `foreachBatch` met een `MERGE`). `complete` herschrijft elke batch de hele tabel en kan niet met een watermark state opruimen.
- Omdat elke rij definitief is, is de Delta-tabel append-only: geen `MERGE` nodig.
- **Checkpoint** (`checkpointLocation`): Kafka-offsets en de state van de open windows. Na een herstart gaat de query verder waar hij stopte. Samen met de transactielog van Delta (één commit per batch-id) wordt elke batch exact één keer geschreven, ook als een batch na een crash opnieuw loopt.
- **Kleine bestanden.** Elke batch die windows sluit, schrijft één bestand per shuffle-partitie, met alle windows die in die batch definitief worden. Live is dat één window per batch, dus 3 kleine bestanden per 5 minuten; tijdens een backfill sluit één batch veel windows in dezelfde 3 bestanden. Daarom staat **auto compaction** aan (`spark.databricks.delta.autoCompact.enabled`, ingesteld bij het starten van de cluster): na een write voegt Delta de kleine bestanden samen tot grotere. De vervangen bestanden horen dan niet meer bij de tabel, maar blijven op schijf.
- **`S2_03_VACUUM`** verwijdert de bestanden die de tabel niet meer gebruikt en ouder zijn dan `retention_hours` (standaard 168 uur = 7 dagen, de standaard van Delta). Korter kan, maar dan is time travel naar oudere versies niet meer mogelijk. Kan draaien terwijl `S2_01` loopt.

Kolommen van `movingsense_zone_avg`:

| Kolom | Type | Inhoud |
|---|---|---|
| `window_start` | timestamp | Begin van het window (UTC) |
| `window_end` | timestamp | Einde van het window (exclusief) |
| `grootheid` | string | `GELUID` / `FIJNSTOF` / `TEMPERATUUR` |
| `zone_lat` | double | Breedtegraad afgerond op 4 decimalen |
| `zone_lon` | double | Lengtegraad afgerond op 4 decimalen |
| `avg_meetwaarde` | double | Gemiddelde van de metingen in die zone en dat window |
| `n_readings` | long | Aantal metingen |

### Wanneer staat een window in Delta?

- Het window `12:00–12:05` sluit zodra een meting van 12:08 of later binnenkomt. De generator stuurt een minuut pas als die voorbij is. Daarna volgt nog tot 30 s tot de volgende trigger, en de append wordt pas in de batch daarna weggeschreven. Reken dus op 4 à 5 minuten na het einde van het window.
- De watermark schuift alleen op als er nieuwe data binnenkomt. Als de generator stopt, worden de laatste windows niet weggeschreven tot er weer berichten komen.

### Watermarktest (`watermark_test = True`)

Toont dat de watermark werkt, terwijl de generator live draait en de query loopt:

1. Er worden twee testberichten naar Kafka gestuurd voor een zone buiten Antwerpen (51.0000 / 4.0000, daar meet de generator nooit):
   - **A**: `tijdstip` 1 minuut geleden, waarde 99.9. Zijn window is nog open.
   - **B**: `tijdstip` 15 minuten geleden, waarde 11.1. Zijn window is al lang gesloten.
2. Na 10 minuten (A's window is dan gesloten en weggeschreven) wordt de testzone uit Delta getoond.
3. Verwacht: enkel A staat in Delta (`avg_meetwaarde` 99.9, `n_readings` 1). B is genegeerd.
4. De cel telt `numRowsDroppedByWatermark` op over alle batches sinds de testberichten verstuurd zijn. Dat is minstens 1 (B), plus eventuele late berichten van de generator zelf.
5. Daarna wordt de testrij weer uit Delta verwijderd.

Resultaat: testberichten verstuurd om 11:37:58 UTC. In Delta stond enkel A, in het window 11:35–11:40 (`avg_meetwaarde` 99.9, `n_readings` 1). Van B (window 11:20–11:25, waarde 11.1) stond er niets in Delta.

## S2_02: heatmap

### Periode

| Parameter | Standaard | Inhoud |
|---|---|---|
| `period_end` | `None` | Einde van de periode, `"yyyy-MM-dd HH:mm:ss"` in UTC. `None` = het einde van het laatste window in Delta |
| `period_minutes` | 5 | Lengte van de periode, een veelvoud van 5. 5 = één window = de vraag van de opdracht |
| `zone_decimals` | 4 | Grootte van een zone op de kaart. 4 = de zones van `S2_01` (≈ 78 m²). Een kleinere waarde maakt grovere zones: de zones van 4 decimalen worden dan afgerond en gewogen samengevoegd (3 = ≈ 111 m × 70 m ≈ 7 800 m², buiten de 10–100 m² van de opdracht). Groter dan 4 kan niet, fijner dan in Delta wordt het niet |
| `zone_shape` | `"rectangle"` | Hoe een zone getekend wordt, zie hieronder |

- De Delta-tabel wordt als gewone batch gelezen, niet als stream. Ze bevat alleen definitieve windows.
- Voor een periode van meer dan 5 minuten worden de windows per zone samengevoegd met een gewogen gemiddelde: `Σ(avg_meetwaarde · n_readings) / Σ n_readings`. Dat is exact het gemiddelde van alle metingen in die periode. Een gewoon gemiddelde van de gemiddelden zou een window met 1 meting even zwaar laten wegen als een window met 10.

### Kaart

- Eén kaart per grootheid (folium, op Leaflet). Interactief in de notebook: zoomen en verschuiven.
- Kleur groen → geel → rood, van de laagste tot de hoogste waarde op die kaart. De schaal is dus relatief per kaart en per periode.
- `zone_shape = "rectangle"`: alle zones samen als één afbeelding, één pixel per zone, met de echte grootte van de zone (inzoomen om de zones te zien). Dat blijft snel, ook met tienduizenden zones. De kaart staat in Web Mercator, dus de rijen worden op de Mercator-schaal geplaatst. Zonder die correctie verschuiven de zones tot 1 à 2 zones.
- `zone_shape = "circle"`: één punt per zone met een tooltip (gemiddelde en aantal metingen). Handig om waarden af te lezen, maar traag met veel zones.
- Achtergrond: `Esri.WorldGrayCanvas` (grijs, zodat de kleuren opvallen). Internet is nodig: folium laadt Leaflet en de achtergrond online, zonder internet blijft de hele kaart leeg.
- Met 500 fietsen in de generator valt er in 5 minuten in de meeste zones maar één meting. Een langere periode (`period_minutes`) of meer fietsen (`N_VEHICLES`) geeft een vollere kaart.

## Resultaten

Alle kaarten zijn gemaakt met de kaartcode van `S2_02` (`zone_shape = "rectangle"`: elke zone op zijn echte grootte) en enkel uit de definitieve windows in Delta. Tijden staan in UTC (lokale tijd = UTC + 1). Kleur: groen = laagste, rood = hoogste waarde op die kaart.

**Zones op het water?** Hier en daar lijkt een zone in de Schelde of op een schor te liggen. Dat komt door de achtergrondkaart, niet door de data. De generator bepaalt land en water met de OpenStreetMap-gegevens van `precompute.py` en meet nooit op water. De achtergrond (`Esri.WorldGrayCanvas`) komt uit een andere bron en tekent oevers en getijdengebieden (zoals het Groot Buitenschoor) net anders. Een grijze OpenStreetMap-achtergrond zou exact passen, maar dan zouden de kaarten van de demorun (gemaakt op Esri, data niet meer beschikbaar) er anders uitzien dan de rest.

### Instellingen van de opdracht: 500 fietsen, 1 meting per minuut

De generator met de instellingen van de opdracht en de coach (`N_VEHICLES = 500`, `MEASUREMENTS_PER_MINUTE = 1`) en één dag historiek (`--backfill-days 1`). Data vanaf 28/10 20:01 UTC, de kaarten gebruiken de periode tot 29/10 20:05 UTC. Elasticsearch (S1) bevat dezelfde run: voor GELUID tussen 29/10 16:00 en 16:05 tellen Elasticsearch en Spark allebei 668 metingen.

#### Eén window van 5 minuten (29/10 16:00–16:05, avondspits)

Het antwoord op de vraag van de opdracht: één grootheid, één tijdstip van 5 minuten, zones van ≈ 78 m².

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 5 minuten](img/01_5min_fijnstof.png) | ![GELUID, 5 minuten](img/01_5min_geluid.png) | ![TEMPERATUUR, 5 minuten](img/01_5min_temperatuur.png) |

In 5 minuten meten 500 fietsen maar ≈ 580 (FIJNSTOF) tot ≈ 900 (TEMPERATUUR) keer, verspreid over ≈ 560 tot ≈ 870 zones: bijna elke zone heeft één meting, en op het niveau van de hele stad is een zone kleiner dan één pixel. Ingezoomd op het centrum blijven er maar enkele tientallen zones over:

![FIJNSTOF, 5 minuten, ingezoomd op het centrum](img/01_5min_fijnstof_zoom.png)

De pipeline werkt (elke zone, elk window, definitief in Delta), maar met deze dichtheid toont één window van 5 minuten op 78 m² vooral waar toevallig een fiets reed. Daarom hieronder langere periodes en grovere zones.

#### Langere periodes: 1 uur en 24 uur

Meerdere windows samen (gewogen gemiddelde per zone, zie [Periode](#periode)).

| | FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|---|
| **1 uur** (29/10 16:00–17:00) | ![FIJNSTOF, 1 uur](img/02_60min_fijnstof.png) | ![GELUID, 1 uur](img/02_60min_geluid.png) | ![TEMPERATUUR, 1 uur](img/02_60min_temperatuur.png) |
| **24 uur** (28/10 20:05 – 29/10 20:05) | ![FIJNSTOF, 24 uur](img/06_24h_fijnstof.png) | ![GELUID, 24 uur](img/06_24h_geluid.png) | ![TEMPERATUUR, 24 uur](img/06_24h_temperatuur.png) |

In 1 uur ≈ 6 400 tot ≈ 9 800 zones, in 24 uur ≈ 70 000 tot ≈ 105 000. Op 78 m² blijft dat ijl: ook over 24 uur heeft een zone hoogstens 8 à 10 metingen. Op stadsniveau zie je het patroon pas vaag (de grote wegen iets geler). Ingezoomd op het centrum, 24 uur FIJNSTOF:

![FIJNSTOF, 24 uur, ingezoomd op het centrum](img/04_zoom_centrum_fijnstof.png)

#### Zones op 3 decimalen

Lat en lon afgerond op 3 decimalen (≈ 111 m × 70 m ≈ 7 800 m²). Dat valt buiten de 10–100 m² van de opdracht en dient enkel om het patroon zichtbaar te maken. De zones van 4 decimalen zijn daarvoor gewogen samengevoegd. Door twee keer af te ronden kan een zone die precies op een grens ligt in de buurzone terechtkomen, wat aan de randen een kleine verschuiving geeft.

| | FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|---|
| **5 minuten** (29/10 16:00–16:05) | ![FIJNSTOF, 5 minuten, 3 decimalen](img/05_5min_3dec_fijnstof.png) | ![GELUID, 5 minuten, 3 decimalen](img/05_5min_3dec_geluid.png) | ![TEMPERATUUR, 5 minuten, 3 decimalen](img/05_5min_3dec_temperatuur.png) |
| **24 uur** (28/10 20:05 – 29/10 20:05) | ![FIJNSTOF, 24 uur, 3 decimalen](img/07_24h_3dec_fijnstof.png) | ![GELUID, 24 uur, 3 decimalen](img/07_24h_3dec_geluid.png) | ![TEMPERATUUR, 24 uur, 3 decimalen](img/07_24h_3dec_temperatuur.png) |

Over 5 minuten helpen grovere zones nauwelijks: er zijn gewoon te weinig metingen (≈ 540 tot ≈ 820 zones, nog altijd bijna één meting per zone). Over 24 uur heeft een zone van 3 decimalen mediaan 4 metingen en is het patroon duidelijk:

- **FIJNSTOF**: hoog langs de Ring, de autosnelwegen en in de haven, laag in de woonwijken.
- **GELUID**: de grote wegen springen eruit, de wijken ertussen zijn stil.
- **TEMPERATUUR**: warmer in het centrum (hitte-eiland), koeler in parken en aan de rand. Over 24 uur zit hier ook het verschil tussen dag en nacht in: een zone die vooral 's nachts gemeten werd, is kouder.

#### Nacht en spits (GELUID, 3 decimalen, telkens 3 uur)

Beide kaarten gebruiken **dezelfde kleurschaal** (30–82 dB), zodat ze te vergelijken zijn. In `S2_02` heeft elke kaart zijn eigen schaal.

| Nacht: 29/10 01:00–04:00 | Avondspits: 29/10 15:00–18:00 |
|---|---|
| ![GELUID, nacht](img/03_geluid_nacht.png) | ![GELUID, avondspits](img/03_geluid_spits.png) |

's Nachts rijden er weinig fietsen (1 679 metingen in 3 uur tegenover 21 822 in de spits): enkele verspreide zones, allemaal groen. In de spits is de hele stad bedekt en zijn de grote wegen luid.

### Demorun: 10 000 fietsen, 3 metingen per minuut

Niet de instellingen van de opdracht (500 fietsen, 1 meting per minuut), maar 60 keer zoveel metingen. Zo is te zien dat de pipeline het ruimtelijke en temporele patroon van de generator correct terugvindt. Data van 28/10 12:50 tot 29/10 13:20 UTC. Elasticsearch (S1) bevat dezelfde run: voor GELUID tussen 16:00 en 16:05 tellen Elasticsearch en Spark allebei 42 599 metingen.

#### Eén window van 5 minuten (28/10 16:00–16:05, avondspits)

Wat de opdracht vraagt: één grootheid, één tijdstip van 5 minuten, zones van ≈ 78 m².

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 5 minuten](img/demo/01_5min_fijnstof.png) | ![GELUID, 5 minuten](img/demo/01_5min_geluid.png) | ![TEMPERATUUR, 5 minuten](img/demo/01_5min_temperatuur.png) |

Op het niveau van de hele stad is een zone kleiner dan één pixel: ondanks ≈ 40 000 zones per grootheid zie je maar losse punten. Ingezoomd op het centrum worden de zones zichtbaar. Ze liggen langs de straten waar fietsen rijden, en nooit op de Schelde:

![FIJNSTOF, 5 minuten, ingezoomd op het centrum](img/demo/01_5min_fijnstof_zoom.png)

#### Eén uur (28/10 16:00–17:00)

Twaalf windows samen (gewogen gemiddelde per zone, zie [Periode](#periode)). Het ruimtelijke patroon wordt duidelijk:

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 1 uur](img/demo/02_60min_fijnstof.png) | ![GELUID, 1 uur](img/demo/02_60min_geluid.png) | ![TEMPERATUUR, 1 uur](img/demo/02_60min_temperatuur.png) |

- **FIJNSTOF**: hoog langs de Ring, de autosnelwegen en in de haven, laag in de woonwijken.
- **GELUID**: de grote wegen springen eruit, de wijken ertussen zijn stil.
- **TEMPERATUUR**: het hitte-eiland in het centrum, koeler in parken en aan de rand.

Ingezoomd op het centrum, zones van ≈ 78 m²:

![FIJNSTOF, 1 uur, ingezoomd op het centrum](img/demo/04_zoom_centrum_fijnstof.png)

#### Nacht en spits (GELUID, telkens 1 uur)

Beide kaarten gebruiken **dezelfde kleurschaal** (30–90 dB), zodat ze te vergelijken zijn. In `S2_02` heeft elke kaart zijn eigen schaal.

| Nacht: 29/10 02:00–03:00 | Avondspits: 28/10 16:00–17:00 |
|---|---|
| ![GELUID, nacht](img/demo/03_geluid_nacht.png) | ![GELUID, avondspits](img/demo/03_geluid_spits.png) |

's Nachts rijden er weinig fietsen (≈ 27 000 zones met een meting tegenover ≈ 388 000 in de spits) en is het overal stil. In de spits zijn de grote wegen luid.

#### Zones op 3 decimalen (28/10 16:00–16:05)

Hetzelfde window van 5 minuten, maar met grovere zones: lat en lon afgerond op 3 decimalen (≈ 111 m × 70 m ≈ 7 800 m²). Dat valt buiten de 10–100 m² van de opdracht en dient enkel ter illustratie. De zones van 4 decimalen zijn daarvoor gewogen samengevoegd. Door twee keer af te ronden kan een zone die precies op een grens ligt in de buurzone terechtkomen, wat aan de randen een kleine verschuiving geeft.

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 3 decimalen](img/demo/05_5min_3dec_fijnstof.png) | ![GELUID, 3 decimalen](img/demo/05_5min_3dec_geluid.png) | ![TEMPERATUUR, 3 decimalen](img/demo/05_5min_3dec_temperatuur.png) |

Met ≈ 2 metingen per zone in plaats van 1 is het patroon al na 5 minuten duidelijk. Op FIJNSTOF springt een hotspot aan de Kennedytunnel eruit: een tijdelijk event van de generator (file of werf).
