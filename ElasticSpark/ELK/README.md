# S1 – MovingSense met de ELK-stack

Generator → Kafka (topic `movingsense`) → **Logstash** → **Elasticsearch** (data stream `metrics-movingsense-default`) → **Kibana**.

| Bestand | Inhoud |
|---|---|
| `docker-compose.logstash.yml` | Override op `DockerSetup/elk_kafka/docker-compose.yml`: Logstash draait de pipeline uit deze map |
| `logstash/pipeline/movingsense.conf` | Logstash-pipeline Kafka → Elasticsearch |
| `elasticsearch/index_template.json` | Index template met vooraf vastgelegde mappings |
| `elasticsearch/install_index_template.sh` | Installeert de template en maakt de data stream aan |
| `queries/*.json` | Elasticsearch-queries (DSL) voor de analysevragen |
| `kibana/movingsense_saved_objects.ndjson` | Kibana-export: data view, Lens (vraag 1), map (vraag 2), dashboard |
| `kibana/import_saved_objects.sh` | Importeert die export in Kibana |

## Opstarten

Eenmalig: voeg `127.0.0.1 kafka` toe aan `/etc/hosts` (Kafka adverteert zichzelf als `kafka:9092`, de generator op de host moet die naam kunnen resolven).

```bash
cd DockerSetup/elk_kafka
COMPOSE="docker compose -f docker-compose.yml -f ../../ElasticSpark/ELK/docker-compose.logstash.yml"

# 1. Elasticsearch, Kibana en Kafka (Logstash nog niet: eerst de mappings vastleggen)
$COMPOSE up -d --build elasticsearch kibana kafka

# 2. Index template + data stream, zodra http://localhost:9200 antwoordt
../../ElasticSpark/ELK/elasticsearch/install_index_template.sh

# 3. Logstash
$COMPOSE up -d --build logstash

# 4. Generator (S1 en S2, zie ElasticSpark/generator): eerst 7 dagen historiek, dan live
python ../../ElasticSpark/generator/generator.py --fast-backfill   # zonder --fast-backfill = enkel live
```

De `setup`-service uit de course-README is niet nodig: in `elasticsearch.yml` staat `xpack.security.enabled: false`, er zijn dus geen gebruikers of wachtwoorden.

Controle:

```bash
curl -s 'localhost:9200/_data_stream/metrics-movingsense-default?pretty'   # status GREEN, template movingsense
curl -s 'localhost:9200/metrics-movingsense-default/_count'
docker logs elk_kafka-logstash-1 2>&1 | grep 'Adding newly assigned partitions'  # 3 consumer threads, 1 partitie elk
curl -s 'localhost:9200/metrics-movingsense-default/_mapping?pretty'           # mapping uit de index template
```

### Het document bekijken zoals Logstash het stuurt

```bash
curl -s 'localhost:9200/metrics-movingsense-default/_search?size=1&filter_path=hits.hits._source&pretty'
```

- Elasticsearch bewaart de JSON die Logstash stuurt ongewijzigd in `_source`; de mapping bepaalt enkel hoe de velden geïndexeerd worden. `filter_path=hits.hits._source` laat de zoekmetadata weg.
- Je ziet de meting zoals de generator ze stuurt (`tijdstip`, `locatie` als `{lat, lon}`, `grootheid`, `meetwaarde`), aangevuld door Logstash met `@timestamp` en het object `data_stream` (`type`, `dataset`, `namespace`).
- De JSON-weergave van een document in Kibana Discover toont **niet** `_source`, maar de velden zoals Elasticsearch ze teruggeeft (`fields`-API):
  - elke waarde is een lijst (`"grootheid": ["FIJNSTOF"]`), omdat een veld in Elasticsearch meerdere waarden kan hebben;
  - geneste velden staan met hun volledige naam (`data_stream.dataset`), zoals ze geïndexeerd zijn;
  - `locatie` staat als GeoJSON-punt met **eerst lengtegraad, dan breedtegraad** (`"coordinates": [4.38, 51.18]`), omgekeerd ten opzichte van `{lat, lon}`.

### Opnieuw beginnen

Een generatorrun met historiek stuurt nieuwe willekeurige waarden voor een periode die al in Elasticsearch kan zitten; zonder reset krijg je dubbele metingen. `ElasticSpark/reset.sh` maakt het Kafka-topic en de Spark-tabel leeg, maar niet Elasticsearch. Stop de generator en voer uit vanuit de repo-root:

```bash
ElasticSpark/reset.sh
curl -s -X DELETE 'localhost:9200/_data_stream/metrics-movingsense-default'
ElasticSpark/ELK/elasticsearch/install_index_template.sh
```

- De index template blijft bestaan; ook als Logstash de data stream zelf opnieuw aanmaakt, krijgt die dus de juiste mappings.
- Logstash hoeft niet herstart te worden: zijn opgeslagen offsets bestaan niet meer in het nieuwe topic, dus valt hij terug op `auto_offset_reset => earliest` en leest het nieuwe topic vanaf het begin.

## Ontwerpkeuzes

### Data stream, geen time series data stream (TSDS)

De opdracht laat de keuze tussen een time series index en een data stream. We kiezen een gewone **data stream**:

- Een data stream is gemaakt voor append-only tijdreeksen: elk document heeft een `@timestamp`, schrijven gebeurt altijd naar de actuele backing index, en oude backing indices kunnen later via rollover/ILM worden opgeruimd.
- Een **TSDS** (`index.mode: time_series`) weigert documenten waarvan de `@timestamp` buiten het tijdvenster van de schrijfindex valt (standaard enkele uren terug). De generator stuurt bij het opstarten een historiek van meerdere dagen en LoRa-berichten komen te laat binnen: die zouden geweigerd worden.
- In een TSDS wordt het document-`_id` afgeleid uit de dimensievelden + `@timestamp`. Een `geo_point` kan geen dimensie zijn, dus twee metingen van dezelfde grootheid op dezelfde seconde op een andere plaats zouden botsen, tenzij we een extra zone-veld toevoegen. Dat gaat in tegen "de berichten opslaan in het formaat waarin ze binnenkomen".

Naam: `metrics-movingsense-default` volgt het Elastic-schema `<type>-<dataset>-<namespace>`. Type `metrics` omdat het numerieke sensormetingen zijn, geen logregels.

### Index template (`elasticsearch/index_template.json`)

De template wordt geïnstalleerd **vóór** Logstash het eerste bericht schrijft, zodat Elasticsearch de types niet zelf raadt (dynamic mapping zou `locatie` als object met twee `float`-velden zien in plaats van als geo_point, en `grootheid` als `text` + `keyword`).

| Veld | Type | Waarom |
|---|---|---|
| `@timestamp` | `date` | Verplicht voor een data stream; Logstash kopieert `tijdstip` hierheen |
| `tijdstip` | `date` | Het meettijdstip zoals het binnenkomt (ISO 8601 met tijdzone) |
| `locatie` | `geo_point` | `{lat, lon}` uit het bericht; nodig voor `geo_distance` (perimeter) en `geotile_grid` (heatmap) en voor Kibana Maps |
| `grootheid` | `keyword` | Vaste waarden `GELUID` / `FIJNSTOF` / `TEMPERATUUR`: exact filteren en groeperen, geen full-text |
| `meetwaarde` | `scaled_float` (factor 100) | Numerieke meting voor `avg`, altijd 2 decimalen. Wordt opgeslagen als geheel getal × 100, dus 10.11 blijft exact 10.11. Met `float` gaf `avg` over metingen van exact 10.11 als resultaat `10.109999656677246` |
| `tags` | `keyword` | Door Logstash gezet bij een fout, bv. `_dateparsefailure` |
| `data_stream.*` | `constant_keyword` | Door Logstash toegevoegd; overal dezelfde waarde, kost geen opslag |

- `"dynamic": false`: onverwachte velden worden niet geïndexeerd (wel bewaard in `_source`), zodat de mapping niet ongemerkt groeit. `strict` zou zulke berichten weigeren en dus metingen verliezen.
- `tags` is wél gemapt: als `tijdstip` niet te parsen is, krijgt het document de verwerkingstijd als `@timestamp` en de tag `_dateparsefailure`. Zo zijn zulke documenten terug te vinden (`tags: _dateparsefailure`) in plaats van ongemerkt op het verkeerde tijdstip te staan.
- `"priority": 500`: Elasticsearch heeft ingebouwde templates voor `metrics-*-*` (prioriteit 100). Er geldt maar één template per index, dus de onze moet een hogere prioriteit hebben.
- 1 primary shard, 0 replica's: één Elasticsearch-node, een replica zou nooit toegewezen kunnen worden (cluster blijft `yellow`).
- Mapping aanpassen: een bestaande backing index verandert niet mee. Na het herinstalleren van de template geeft `POST metrics-movingsense-default/_rollover` de data stream een nieuwe backing index met de nieuwe mapping; de oude data blijft staan. Zo zijn `meetwaarde` (`float` → `scaled_float`) en `tags` op 27/10 ingevoerd.
- De template wordt met een script geïnstalleerd en niet door Logstash: met `data_stream => true` laat de Logstash-output geen eigen template-opties toe.

### Logstash-pipeline (`logstash/pipeline/movingsense.conf`)

- **Input**: `kafka`-plugin op topic `movingsense`, `codec => json` zet de JSON-waarde om naar velden.
  - Eigen `group_id`: Logstash en Spark (S2) zijn aparte consumer groups en krijgen dus elk alle berichten.
  - `consumer_threads => 3`: één thread per partitie van het topic.
  - `auto_offset_reset => earliest`: bij de eerste start wordt ook gelezen wat al op het topic staat; daarna gaat Logstash verder vanaf de opgeslagen offset.
- **Filter**: alleen `date` (`tijdstip` → `@timestamp`) en het verwijderen van Logstash' eigen velden (`@version` en het hele `event`-object, waarin Logstash o.a. `event.original` zet). De meting zelf blijft ongewijzigd.
- **Output**: `elasticsearch` met `data_stream => true`.
- De pipeline-map van de course-setup bevat een voorbeeld (`logstash.conf`, topic `Test`). Logstash voegt **alle** `.conf`-bestanden in de pipeline-map samen tot één pipeline; daarom mount de override enkel deze map en blijft `DockerSetup/` ongewijzigd.

## Analysevragen: Elasticsearch-queries (`queries/`)

Beide queries filteren eerst (in `bool.filter`: geen relevantiescore, resultaat wordt gecachet) en berekenen dan het gemiddelde met een aggregation. `"size": 0`: we hebben enkel de aggregations nodig, geen individuele documenten.

Uitvoeren met curl (vanuit de repo-root):

```bash
curl -s -H 'Content-Type: application/json' 'localhost:9200/metrics-movingsense-default/_search?pretty' \
-d @ElasticSpark/ELK/queries/q1_evolutie_grootheid_op_coordinaat.json
```

of in Kibana → Dev Tools: `GET metrics-movingsense-default/_search` met de inhoud van het bestand als body.

### Vraag 1: evolutie van één grootheid op één coördinaat (`q1_evolutie_grootheid_op_coordinaat.json`)

Op exact één coördinaat valt (bijna) nooit een meting, dus nemen we een perimeter.

- **Filter:** `term` op de grootheid (`GELUID`), `geo_distance` van 100 m rond het coördinaat (Groenplaats, 51.2189 / 4.4011), `range` op de laatste 7 dagen.
- **Aggregation:** `date_histogram` met een bucket per uur (in Belgische tijd) = één tijdstip; daarin `avg` van `meetwaarde`.
- Aanpassen: `grootheid`, `lat`/`lon`, `distance` en `fixed_interval`. `now-7d` is relatief: de query werkt na elke reset zonder aanpassing.
- Afweging perimeter/interval: een kleinere perimeter of korter interval is lokaler, maar met 500 fietsen valt er dan ~0 metingen per bucket. 100 m en 1 uur geven nu al maar 1 à 3 metingen per uur (zie testresultaat). De `doc_count` per bucket staat in het resultaat en toont hoe dun een bucket is.

### Vraag 2: heatmap van één grootheid voor één tijdstip van 5 minuten (`q2_heatmap_grootheid_5_minuten.json`)

- **Filter:** `term` op de grootheid (`FIJNSTOF`) en een `range` van 5 minuten: `now-12m` tot `now-7m`. De generator stuurt elke minuut pas na afloop en LoRa-berichten komen tot 6 minuten na die minuut binnen; een venster dat 7 minuten geleden eindigde is dus volledig.
- Het venster is relatief, zodat de query na elke reset werkt zolang de generator live draait. Voor de vergelijking met Spark (tumbling windows op veelvouden van 5 minuten) vervang je het door een vast venster, bv. `"gte": "2026-10-27T10:00:00+01:00", "lt": "2026-10-27T10:05:00+01:00"`.
- **Aggregation:** `geotile_grid` met precisie 22 en daarin `avg` van `meetwaarde`: één bucket per zone met de gemiddelde waarde. De bucket-key `22/x/y` is de kaarttegel (zoomniveau/kolom/rij).
- **Resolutie:** een tegel op zoomniveau z is 40 075 km / 2^z breed aan de evenaar, maal cos(breedtegraad). Op 51,2° (cos = 0,626):

  | Raster | Cel in Antwerpen | Oppervlakte | 10–100 m²? |
  |---|---|---|---|
  | `geotile_grid` 21 | 12,0 m × 12,0 m | ≈ 143 m² | te groot |
  | **`geotile_grid` 22** | **6,0 m × 6,0 m** | **≈ 36 m²** | **ja (gekozen)** |
  | `geotile_grid` 23 | 3,0 m × 3,0 m | ≈ 9 m² | te klein |
  | `geohash_grid` 8 | 19,1 m × 23,9 m | ≈ 457 m² | te groot |
  | `geohash_grid` 9 | 4,8 m × 3,0 m | ≈ 14 m² | ja |

  `geotile_grid` 22 zit het dichtst bij de Spark-zone en heeft vierkante cellen, die ook overeenkomen met de kaarttegels van Kibana Maps.
- Spark (S2) rondt af op 4 decimalen (≈ 11 m × 7 m ≈ 78 m², bevestigd door de docent, zie `questions.md`). Elasticsearch heeft geen raster dat exact daarmee overeenkomt; `geotile_grid` 22 is het dichtstbijzijnde ingebouwde raster binnen 10–100 m². Dat is een verschilpunt voor de vergelijking S1/S2.

### Testresultaat (27/10, generator met 1 dag historiek, 500 fietsen)

| Query | Duur | Metingen | Buckets |
|---|---|---|---|
| Vraag 1 | 54–228 ms | 29–78 (GELUID, 100 m rond Groenplaats, 24 u) | 24–25 uren, 1 à 3 metingen per uur |
| Vraag 2 | 36–162 ms | 326–375 (FIJNSTOF, 5 min) | 318–373 zones |

Twee runs (elke generatorrun is willekeurig).

Lege uren bij vraag 1 vallen vooral 's avonds en 's nachts (bv. 20:00, 21:00, 00:00–04:00), wanneer weinig fietsen rijden; met zo weinig metingen kan ook overdag een uur leeg zijn (in de tweede run 09:00).

Met 500 fietsen is de data dun: in de heatmap valt per zone bijna altijd maar één meting, zodat het "gemiddelde" meestal één waarde is. Meer fietsen in de generator (`N_VEHICLES`) maakt beide analyses zinvoller.

## Analysevragen: Kibana (`kibana/`)

Importeren (Kibana op http://localhost:5601): `ElasticSpark/ELK/kibana/import_saved_objects.sh`. Daarna: Dashboards → **MovingSense - Analysevragen (S1)**.

| Object | Id | Inhoud |
|---|---|---|
| Data view | `movingsense` | `metrics-movingsense-*`, tijdveld `@timestamp` |
| Lens | `movingsense-q1` | Vraag 1 |
| Map | `movingsense-q2` | Vraag 2: overzicht in vakken (zoom 11–13) en zones van ≈ 36 m² (zoom 14) |
| Dashboard | `movingsense-dashboard` | Beide vragen samen |

### Vraag 1: Lens-lijngrafiek

- Zelfde filters als de DSL-query: KQL `grootheid : "GELUID"` en een custom filter (Query DSL) `geo_distance` 100 m rond Groenplaats; `@timestamp` per uur.
- Linkeras: gemiddelde meetwaarde (dB). Rechteras: aantal metingen per uur, zodat zichtbaar is op hoeveel metingen elk gemiddelde steunt. Uren zonder metingen zijn gaten in de lijn.
- Het filterlabel toont "Warning": Kibana markeert zo een custom DSL-filter dat met de hand in een saved object staat. Het filter wordt wel toegepast: de grafiek toont maximaal 9 metingen per uur, net als de DSL-query (77 metingen in 24 u), tegenover 89.520 GELUID-metingen in heel Antwerpen.

### Vraag 2: kaart met twee lagen, wisselend op zoomniveau

Beide lagen zijn van het type *Clusters* (`ES_GEO_GRID` op `locatie`): dezelfde `geotile_grid` + `avg` als de DSL-query, met filter `grootheid : "FIJNSTOF"` en tijdvenster `now-12m` tot `now-7m`. Kleur = gemiddelde meetwaarde (geel → rood). De kaart opent op zoom 11 en kan zoomen tussen 11 en 14.

| Zoom | Laag | Resolutie | Precisie | Cel in Antwerpen | Weergave |
|---|---|---|---|---|---|
| 11 | Overzicht | Most fine (+4) | 15 | ≈ 766 m | vakken |
| 12 | Overzicht | Most fine (+4) | 16 | ≈ 383 m | vakken |
| 13 | Overzicht | Most fine (+4) | 17 | ≈ 192 m | vakken |
| **14** | **Analysevraag** | **Super fine (+8)** | **22** | **≈ 6 m × 6 m ≈ 36 m²** | **punten** |

- **Analysevraag (zoom 14).** Alleen deze laag beantwoordt de vraag (resolutie tussen 10 en 100 m²). Kibana vraagt per kaarttegel op zoom z een `geotile_grid` met precisie z + delta (Coarse +2, Fine +3, Most fine +4, Super fine +8; zo staat het in de broncode van Kibana). Op zoom 14 met *Super fine* is dat 14 + 8 = 22. Op zoom 13 zou het 21 zijn (≈ 143 m², te groot), op zoom 15 23 (≈ 9 m², te klein); daarom kan de kaart niet verder dan 14 en is deze laag alleen op 14 zichtbaar.
  - Een paneel van ~1400 px breed toont op zoom 14 ongeveer 4 km. De data dekt heel Antwerpen: **verschuif de kaart** om andere wijken te zien.
  - Een cel van 6 m is op zoom 14 maar 2 pixels breed (een kaarttegel van ≈ 1 530 m wordt 512 px getekend; nagemeten in de vectortegel van `_mvt`). Elke cel wordt daarom getekend als **punt op het celmidden** (weergave "points" i.p.v. "grid"); de aggregatie blijft per cel van 36 m².
- **Overzicht (zoom 11–13).** Toont de hele stad als echte vakken, zodat het patroon in één oogopslag leesbaar is. Deze laag beantwoordt de analysevraag niet (de vakken zijn veel groter dan 100 m²); ze is een extra overzicht.
  - Met *Most fine* is een vak op elk zoomniveau 32 px breed; het zoomniveau bepaalt dus hoeveel meter een vak is. De stad inclusief haven is ≈ 19 km × 26 km en past pas op zoom 11 in het paneel.
  - Precisie = zoomniveau naar boven afgerond + 4. Op een tussenliggend zoomniveau (bv. 11,5) krijg je dus al de vakken van zoom 12.
  - Gemeten met 10 000 fietsen en 6 metingen per minuut (30/10 16:00–16:05 UTC): 399 / 1 402 / 4 866 vakken op zoom 11 / 12 / 13, met een mediaan van 137 / 40 / 11 metingen per vak. Op zoom 14 heeft 93 % van de cellen maar één meting. Met de instellingen van de opdracht (500 fietsen, 1 meting per minuut) waren het op zoom 11 185 vakken met een mediaan van 2 metingen.
  - Het kleurbereik in de legende (≈ 5–27) berekent Kibana uit de afzonderlijke metingen, niet uit de gemiddelden per vak. De gemiddelden per vak liggen dichter bij elkaar, dus de vakken verschillen minder in kleur dan de punten op zoom 14.
- **Aandachtspunten bij het aanpassen van de kaart:**
  - Kibana gebruikt vectortegels (`MVT_VECTOR`) alleen bij *Super fine*; bij Coarse, Fine en Most fine is een grid-laag een `GEOJSON_VECTOR`-laag (één zoekopdracht over het kaartbeeld i.p.v. per tegel). Een laag die als `MVT_VECTOR` met *Most fine* in het saved object staat, toont wel de randen van de vakken maar geen kleur: de kleurschaal zoekt dan het veld `avg_of_meetwaarde`, terwijl de tegels `avg_of_meetwaarde.value` bevatten.
  - De kaartbibliotheek (MapLibre) verbergt een laag vanaf zijn `maxZoom`. De puntenlaag staat daarom op zoom 14–24 (de kaart zelf gaat niet verder dan 14) en de overzichtslaag op 11–13,99. Met 14–14 zou de puntenlaag nooit zichtbaar zijn.
- Het laagtype *Heat map* van Kibana is niet gebruikt: dat toont de dichtheid (aantal of som), niet het gemiddelde per zone.
- De achtergrondkaart komt van de Elastic Maps Service (internet nodig). Zonder internet blijven de punten en vakken zichtbaar, enkel zonder straten.

### Screenshots

Alle screenshots met uitleg staan in [`img/README.md`](img/README.md). Dezelfde data als de S2-afbeeldingen, zodat een echte vergelijking mogelijk is (zie [`../VERGELIJKING.md`](../VERGELIJKING.md)).

| Vraag 1: evolutie GELUID rond Groenplaats | Vraag 2: heatmap FIJNSTOF, 5 minuten |
|---|---|
| ![Vraag 1](img/q1_evolutie_geluid_groenplaats.png) | ![Vraag 2](img/q2_heatmap_fijnstof_5min.png) |

### Dashboard

Het dashboard gebruikt standaard "Last 24 hours" (voor vraag 1). Het kaartpaneel heeft een eigen tijdsbereik (`now-12m` tot `now-7m`), zichtbaar als badge op het paneel, zodat de heatmap altijd over 5 minuten gaat. Het paneel opent op zoom 11 met het overzicht van de stad; zoom in tot 14 voor de zones van de analysevraag.
