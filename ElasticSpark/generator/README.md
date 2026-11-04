# Generator – MovingSense event generator (S1 en S2)

Python-applicatie (geen Spark) die Velo-fietsen met sensoren simuleert. Elke fiets in gebruik stuurt elke minuut één meting naar Kafka (topic `movingsense`). Logstash (S1) en Spark Structured Streaming (S2) lezen allebei van dat topic.

## Inhoudstafel

- [Opstarten](#opstarten)
- [Bericht](#bericht)
- [Kafka: sleutel en partitionering](#kafka-sleutel-en-partitionering)
- [Ruimtelijk en temporeel patroon](#ruimtelijk-en-temporeel-patroon)
  - [Raster (`precompute.py`)](#raster-precomputepy)
  - [Fietsen die rondrijden](#fietsen-die-rondrijden)
  - [Meetwaarde per grootheid](#meetwaarde-per-grootheid)
  - [Events: tijdelijke hotspots](#events-tijdelijke-hotspots)
- [LoRa: late en verloren berichten](#lora-late-en-verloren-berichten)
- [Historiek (backfill)](#historiek-backfill)
- [Opnieuw beginnen](#opnieuw-beginnen)

| Bestand | Inhoud |
|---|---|
| `generator.py` | De generator: fietsen, meetwaarden, events, LoRa-vertraging, live versturen naar Kafka |
| `backfill.py` | Snelle historiek: dezelfde simulatie in parallelle processen, verstuurd met `confluent-kafka` |
| `precompute.py` | Eenmalig: bouwt het raster van Antwerpen uit OpenStreetMap |
| `antwerp_cells.npz` | Resultaat van `precompute.py` (in Git, zodat precompute niet opnieuw moet) |
| `cache/` | Cache van de OpenStreetMap-antwoorden van `precompute.py` (niet in Git, staat in `.gitignore`) |
| `../reset.sh` | Maakt het Kafka-topic en de Spark-tabel leeg (zie [Opnieuw beginnen](#opnieuw-beginnen)) |

## Opstarten

Eenmalig:

- Voeg `127.0.0.1 kafka` toe aan het hosts-bestand: `C:\Windows\System32\drivers\etc\hosts` op Windows, `/etc/hosts` op Linux/macOS. De generator verbindt met `127.0.0.1:9092`, maar Kafka adverteert zichzelf als `kafka:9092`.
- `pip install numpy kafka-python tzdata` (en `confluent-kafka` voor `--fast-backfill`).
- `precompute.py` hoeft niet: `antwerp_cells.npz` staat in Git. Opnieuw bouwen kan met `pip install osmnx shapely pyproj` en `python precompute.py`.

Kafka moet draaien (zie `ElasticSpark/ELK/README.md`, stap 1). Daarna vanuit de repo-root:

```bash
python ElasticSpark/generator/generator.py                                    # enkel live
python ElasticSpark/generator/generator.py --backfill-days 1                  # 1 dag historiek in dit proces, dan live
python ElasticSpark/generator/generator.py --fast-backfill                    # 7 dagen historiek in parallel, dan live
python ElasticSpark/generator/generator.py --fast-backfill --backfill-days 20 --workers 4
python ElasticSpark/generator/backfill.py                                     # enkel 7 dagen historiek, niet live
```

| Start | Standaard historiek | Instelling bovenaan `generator.py` |
|---|---|---|
| `generator.py` | 0 dagen (enkel live) | `BACKFILL_DAYS` |
| `generator.py --fast-backfill` | 7 dagen | `FAST_BACKFILL_DAYS` |
| `backfill.py` | 7 dagen | `FAST_BACKFILL_DAYS` |

`--backfill-days N` (of `--days N` bij `backfill.py`) gaat altijd voor op de standaard, ook samen met `--fast-backfill`. `--workers` is standaard het aantal cores − 1.

De generator print elke live minuut het aantal verstuurde, late en verloren berichten, en elk event dat start (`[event] concert @ Sportpaleis at lat ..., lon ..., Tue 27/10 19:12 - 23:05`).

Alle instellingen staan bovenaan `generator.py` in het blok `CONFIG`, bv. `N_VEHICLES` (aantal fietsen, nu 500), `SENSOR_CHANCE` en `SEED` (vast getal = reproduceerbare run).

## Bericht

Eén bericht = één meting van één grootheid:

```json
{"tijdstip": "2026-10-23T12:02:03+00:00",
 "locatie": {"lat": 51.219756, "lon": 4.384212},
 "grootheid": "GELUID",
 "meetwaarde": 63.2}
```

| Veld | Waarom zo |
|---|---|
| `tijdstip` | ISO 8601 in UTC, het moment van meten (niet van versturen). Een laat bericht houdt zijn oorspronkelijke tijdstip, zodat Elasticsearch en Spark het bij de juiste periode zetten |
| `locatie` | Object `{lat, lon}`: Elasticsearch herkent dit rechtstreeks als `geo_point`. 6 decimalen ≈ 0,1 m |
| `grootheid` | `GELUID` (dB), `FIJNSTOF` (µg/m³) of `TEMPERATUUR` (°C) |
| `meetwaarde` | 2 decimalen |

Het voertuig staat niet in het bericht: volgens de opdracht is het niet van belang welk voertuig een meting deed.

## Kafka: sleutel en partitionering

**Sleutel = de zone**: lat en lon afgerond op 4 decimalen, bv. `"51.2198_4.3842"` (≈ 11 m × 7 m ≈ 78 m²). Dat is dezelfde zone waarop Spark groepeert (`ZONE_DECIMALS = 4`, bevestigd door de docent, zie `questions.md` Ronde 6).

- Kafka kiest de partitie met een hash (murmur2) van de sleutel. Alle metingen van één zone komen dus altijd in dezelfde partitie, en binnen een partitie blijft de volgorde behouden.
- Antwerpen telt ≈ 2,6 miljoen mogelijke zones (≈ 204 km² / 78 m²). In 5 minuten krijgen er overdag maar ≈ 1 500 een meting. De hash verdeelt ze gelijkmatig over de partities, er is geen "hete" partitie.
- Alternatieven die we niet kozen:
  - **Grootheid als sleutel**: maar 3 sleutels voor 3 partities. Twee grootheden kunnen in dezelfde partitie vallen en de volumes verschillen (de kans op een sensor verschilt per grootheid), dus de partities worden ongelijk belast. `ElasticSpark/DEMOS.ipynb` (sectie 1) toont het met onze data: met de grootheid als sleutel komen GELUID en FIJNSTOF samen in partitie 1 en blijft partitie 0 leeg (0 % / 58 % / 42 %). Met de zone als sleutel is het 33 % / 33 % / 34 %.
  - **Voertuig als sleutel**: staat niet in het bericht en is volgens de opdracht niet relevant.
  - **Geen sleutel**: verdeling zonder enig verband tussen berichten in een partitie.
- De generator rondt de zone half-up af, zoals Spark's `round()`, en rekent daarvoor op hele micrograden. `np.round` rondt half-to-even af en zou bij een waarde als 51.21975 een andere zone geven dan Spark.
- `backfill.py` gebruikt `confluent-kafka` met `partitioner = murmur2_random`. Zo krijgt dezelfde sleutel dezelfde partitie als bij `kafka-python` in `generator.py` (beide murmur2 zoals Java). De standaardpartitioner van `confluent-kafka` zou andere partities kiezen.
- **3 partities** (`KAFKA_NUM_PARTITIONS` in `DockerSetup/elk_kafka/docker-compose.yml`, en `PARTITIONS` in `reset.sh`). Logstash leest met 3 consumer threads, één per partitie. Spark leest elke batch met één taak per Kafka-partitie, dus 3 leestaken (`minPartitions` = 3 verandert daar niets aan, zie `SparkStreaming/README.md`).
- **Waarom 3.** Binnen een consumer group leest elke partitie door hoogstens één consumer. 3 partities = 3 consumer threads van Logstash, die dus allemaal werk hebben. Meer partities helpen pas als er ook meer consumers zijn, en voor ons volume (≈ 300 berichten per minuut met 500 fietsen) is 3 ruim genoeg. Partities kunnen later toegevoegd worden, niet verwijderd. Toevoegen verandert wel welke partitie een sleutel krijgt (hash modulo het aantal partities), dus dan liggen de oude en nieuwe berichten van een zone in verschillende partities.
- **Eén broker, replicatiefactor 1.** Een broker is één Kafka-server die partities opslaat en producers en consumers bedient. De `docker-compose.yml` van de cursus start er één, dus elke partitie bestaat maar één keer. In productie draai je meerdere brokers: de partities worden dan over de brokers verdeeld (opslag en werk gespreid), en met een replicatiefactor van bv. 3 heeft elke partitie kopieën op andere brokers, zodat ze blijft bestaan als een broker uitvalt.
- **Spark en de sleutel.** Spark weet niet hoe Kafka gepartitioneerd is en kan de shuffle voor de `groupBy` dus niet overslaan. Bij een aggregatie met state eist Spark bovendien zijn eigen hash-partitionering, zodat de state van een groep in elke batch in dezelfde partitie zit. In Flink kan dat wel (`reinterpretAsKeyedStream`, experimenteel). De sleutel maakt de shuffle wel kleiner: vóór de shuffle aggregeert Spark per taak (`partial_avg`: som en aantal per groep). Omdat alle metingen van een zone in dezelfde Kafka-partitie en dus in dezelfde leestaak zitten, gaat er per groep maar één rij door de shuffle. Bij een willekeurige verdeling kan dezelfde groep in elke taak voorkomen en dus tot (aantal taken) rijen opleveren.
- **Hoeveel dat oplevert**, hangt af van het aantal rijen per groep per micro-batch: de winst is het grootst bij veel rijen per groep en veel verschillende groepen, en is hoogstens een factor gelijk aan het aantal leestaken (bij ons 3). Bij weinig verschillende groepen is de shuffle sowieso klein, hoe de data ook verdeeld is. Met 500 fietsen heeft een groep (window × grootheid × zone) bijna altijd maar één meting, dus is de winst bij ons klein. Met veel meer fietsen of grovere zones groeit ze.
- **Waar de sleutel nog meer oplevert.** Bij een consumer die per partitie werkt en zelf state per zone bijhoudt, zonder shuffle. Bv. meerdere instanties van een Python-consumer in één consumer group die alarm geven als een zone 5 metingen na elkaar boven een grens zit: elke instantie krijgt eigen partities en ziet dus alle metingen van zijn zones, in volgorde. Met een willekeurige sleutel zouden de metingen van één zone over meerdere instanties verspreid zijn.

**Controle op het echte topic**: `ElasticSpark/DEMOS.ipynb`, sectie 1.6, toont het aantal berichten per partitie sinds het topic is aangemaakt (Kafka moet draaien). Bij een gelijkmatige verdeling liggen de drie aantallen dicht bij elkaar.

## Ruimtelijk en temporeel patroon

De opdracht vraagt dat een heatmap duidelijke variatie toont in de stad en doorheen de tijd. Daarvoor rekent de generator met de echte kaart van Antwerpen en met tijdspatronen.

### Raster (`precompute.py`)

- De grens van de gemeente Antwerpen (≈ 204 km²) uit OpenStreetMap, verdeeld in cellen van 10 m × 10 m in Belgian Lambert 72 (eenheid meter).
- Per cel de afstand tot grote wegen (motorway, trunk, primary), parken, water, industrie/haven en het centrum (Groenplaats).
- Locaties voor concerts: Sportpaleis, Groenplaats, Park Spoor Noord, Antwerpen-Centraal, Stadspark, Het Steen. Ze worden opgezocht (geocode), niet hardgecodeerd.
- Een gewicht per cel: hoe dichter bij het centrum of een grote weg, hoe meer fietsen. Op water wordt nooit gemeten.

### Fietsen die rondrijden

- Elke fiets heeft een vaste set sensoren (`SENSOR_CHANCE`: geluid 60 %, fijnstof 50 %, temperatuur 70 %, minstens één). Een meting is telkens voor één van de sensoren van die fiets.
- Fietsen springen niet: ze maken ritten van 5 tot 25 minuten aan 7 tot 25 km/u, met korte stops (verkeerslicht, winkel). Na een rit blijven ze staan waar de rit eindigde.
- Elke minuut proberen ze 5 richtingen rond hun huidige richting en kiezen ze er één, met meer kans naar drukke plaatsen. Water en de stadsgrens zijn verboden, op een doodlopend punt keren ze om.
- De Schelde over gaat via de Sint-Annatunnel of de Kennedytunnel. In een tunnel sturen ze niets (LoRa bereikt niet ondergronds).
- Het aandeel fietsen in gebruik volgt een uurtabel (`ACTIVITY_WEEKDAY` / `ACTIVITY_WEEKEND`): 's nachts 5 %, pieken in de ochtend- en avondspits op weekdagen. 's Nachts zijn er dus weinig metingen.

### Meetwaarde per grootheid

| Grootheid | Formule (vereenvoudigd) | Patroon op de kaart |
|---|---|---|
| GELUID (dB) | 42 + 28 · nabijheid weg · verkeer + 5 · verkeer − 6 in een park + ruis, begrensd tot 30–115 | Lawaai langs grote wegen, vooral tijdens de spits, stil in parken |
| FIJNSTOF (µg/m³) | 6 + 14 · nabijheid weg · verkeer + 12 · nabijheid haven + weer + ruis, minstens 1 | Hoog langs wegen en in de haven, varieert met het weer |
| TEMPERATUUR (°C) | seizoen + dagverloop + weer + hitte-eiland · (1 + 2 · nacht) − 1,5 in een park − 1 bij water + ruis | Warmer in het centrum (vooral 's nachts), koeler in parken en aan het water |

- **Verkeer** volgt een uurtabel (`TRAFFIC_WEEKDAY` / `TRAFFIC_WEEKEND`): 0,15 's nachts tot ≈ 1 in de avondspits. Waarden tussen twee uren worden per minuut geïnterpoleerd.
- **Nabijheid** neemt exponentieel af met de afstand: weg voor geluid over ≈ 80 m, voor fijnstof over ≈ 150 m, haven over ≈ 1,5 km, centrum over ≈ 2,5 km.
- **Seizoen**: ≈ 4 °C half januari tot ≈ 18 °C half juli. **Dagverloop**: ± 4 °C, het warmst rond 15 u.
- **Weer**: één waarde voor heel de stad die traag rond 0 schommelt (Ornstein-Uhlenbeck-proces). Warme/koude periodes duren typisch 3 dagen (σ 3 °C), smog/schone lucht typisch 1 dag (σ 6 µg/m³).
- Tijdspatronen werken in Belgische tijd (`Europe/Brussels`). De simulatieklok zelf loopt in UTC, zodat de omschakeling naar zomer- of wintertijd geen dubbele of ontbrekende minuten geeft.

### Events: tijdelijke hotspots

Bovenop het vaste patroon starten er willekeurig events (`EVENT_TYPES`). Hun effect neemt af met de afstand tot het midden (Gauss-vorm) en bouwt op en af aan het begin en einde.

| Event | Wanneer | Waar | Duur, straal | Extra in het midden |
|---|---|---|---|---|
| Concert | ≈ 1,8 per dag, start 18–21 u | Eén van de concertlocaties | 3–5 u, 200–350 m | +25 dB, +4 µg/m³, +0,8 °C |
| Werf | ≈ 2,4 per weekdag, start 7–9 u | Overal, de helft naast een grote weg (wegenwerken) | 6–9 u, 80–150 m | +18 dB, +25 µg/m³ |
| File | ≈ 2,5 per weekdag tijdens de spits, + 2 per dag per wegenwerk | Op een grote weg, bij wegenwerken binnen 300 m | 1–3 u, 300–500 m | +8 dB, +15 µg/m³, +0,3 °C |

Zo verandert de heatmap ook van uur tot uur en van dag tot dag, niet alleen volgens een vast schema.

## LoRa: late en verloren berichten

| Instelling | Waarde | Gevolg |
|---|---|---|
| `LATE_FRACTION` | 3 % | Komt 1 tot 6 minuten te laat binnen (`LATE_DELAY_MIN`), met het oorspronkelijke `tijdstip` |
| `DROP_FRACTION` | 1 % | Komt nooit aan |
| In een tunnel | – | Geen meting |

De vertraging loopt bewust tot over de watermark van 3 minuten van Spark. Een deel van de late berichten valt daardoor binnen de watermark en telt nog mee, een ander deel komt te laat en wordt door Spark genegeerd (zie `ElasticSpark/SparkStreaming/README.md`). Elasticsearch slaat ze allemaal op.

Live verstuurt de generator een minuut pas als die minuut voorbij is. Late berichten wachten in een wachtrij (heap op aankomsttijd) en worden verstuurd in de minuut waarin ze "aankomen".

## Historiek (backfill)

Met `--backfill-days N` begint de simulatie N dagen in het verleden. Die minuten worden zo snel mogelijk verstuurd, daarna gaat de generator live verder. Zo is er bij het opstarten meteen genoeg data voor de analyses over de tijd (S1 vraag 1).

- `generator.py` alleen: één proces met `kafka-python`. Standaard geen historiek (`BACKFILL_DAYS = 0`). Traag voor meerdere dagen met veel fietsen.
- `--fast-backfill`: de historiek gaat via `backfill.py`, standaard 7 dagen (`FAST_BACKFILL_DAYS`).
  - Fietsen beïnvloeden elkaar niet, dus de vloot wordt verdeeld over meerdere **processen** (geen threads: Python voert maar één thread tegelijk uit voor dit rekenwerk). Verstuurd met `confluent-kafka` (C-bibliotheek, veel sneller).
  - Weer en events horen bij de hele stad. Elk proces trekt ze uit dezelfde random generator met dezelfde seed, dus alle processen zien exact hetzelfde weer en dezelfde events.
  - De processen blijven in de pas: na elke gesimuleerde minuut stuurt elk proces eerst al zijn gebufferde berichten naar Kafka (`flush`) en wacht het dan op de andere (barrier). Anders zou één proces uren simulatietijd voor kunnen lopen, en dan zou Spark's watermark de berichten van de tragere processen als te laat weggooien.
  - Dat in de pas lopen kost tijd: elke minuut wacht op het traagste proces. 7 dagen met 20 000 fietsen duurde zo ≈ 10 minuten in plaats van ≈ 2 minuten zonder barrier, maar de berichten staan wel in tijdsvolgorde in Kafka.
  - De backfill zelf duurt even. Daarom herhaalt de generator hem tot hij (bijna) bij is, en gaat hij live verder met de fietsen, het weer en de events waar de backfill stopte.
  - De simulatiecode is die van `generator.py`, dus historiek en live data zien er hetzelfde uit.

## Opnieuw beginnen

Elke generatorrun met historiek stuurt nieuwe willekeurige waarden voor een periode die al in Kafka, Delta of Elasticsearch kan zitten. Stop eerst de generator en de Spark-streamingquery, en voer dan uit vanuit de repo-root:

```bash
ElasticSpark/reset.sh        # vraagt bevestiging, -y = zonder
```

- `reset.sh` is een bash-script: op Windows uitvoeren in WSL of Git Bash, niet in PowerShell.
- Verwijdert het topic `movingsense` en maakt het opnieuw aan met 3 partities.
- Verwijdert de Delta-tabel `spark-warehouse/movingsense_zone_avg` en de checkpoint van de streamingjob.
- Elasticsearch wordt niet leeggemaakt, zie `ElasticSpark/ELK/README.md` → Opnieuw beginnen.
- Als de generator nog draait terwijl het topic weg is, maakt Kafka het automatisch opnieuw aan met het standaardaantal partities. Daarom eerst de generator stoppen.
