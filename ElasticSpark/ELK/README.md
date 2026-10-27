# S1 – MovingSense met de ELK-stack

Generator → Kafka (topic `movingsense`) → **Logstash** → **Elasticsearch** (data stream `metrics-movingsense-default`) → **Kibana**.

| Bestand | Inhoud |
|---|---|
| `docker-compose.logstash.yml` | Override op `DockerSetup/elk_kafka/docker-compose.yml`: Logstash draait de pipeline uit deze map |
| `logstash/pipeline/movingsense.conf` | Logstash-pipeline Kafka → Elasticsearch |
| `elasticsearch/index_template.json` | Index template met vooraf vastgelegde mappings |
| `elasticsearch/install_index_template.sh` | Installeert de template en maakt de data stream aan |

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
python ../../ElasticSpark/generator/generator.py            # --backfill-days 0 = enkel live
```

De `setup`-service uit de course-README is niet nodig: in `elasticsearch.yml` staat `xpack.security.enabled: false`, er zijn dus geen gebruikers of wachtwoorden.

Controle:

```bash
curl -s 'localhost:9200/_data_stream/metrics-movingsense-default?pretty'   # status GREEN, template movingsense
curl -s 'localhost:9200/metrics-movingsense-default/_count'
docker logs elk_kafka-logstash-1 2>&1 | grep 'Adding newly assigned partitions'  # 3 consumer threads, 1 partitie elk
```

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
| `meetwaarde` | `float` | Numerieke meting voor `avg`; 2 decimalen, dus `float` volstaat |
| `data_stream.*` | `constant_keyword` | Door Logstash toegevoegd; overal dezelfde waarde, kost geen opslag |

- `"dynamic": false`: onverwachte velden worden niet geïndexeerd (wel bewaard in `_source`), zodat de mapping niet ongemerkt groeit. `strict` zou zulke berichten weigeren en dus metingen verliezen.
- `"priority": 500`: Elasticsearch heeft ingebouwde templates voor `metrics-*-*` (prioriteit 100). Er geldt maar één template per index, dus de onze moet een hogere prioriteit hebben.
- 1 primary shard, 0 replica's: één Elasticsearch-node, een replica zou nooit toegewezen kunnen worden (cluster blijft `yellow`).
- De template wordt met een script geïnstalleerd en niet door Logstash: met `data_stream => true` laat de Logstash-output geen eigen template-opties toe.

### Logstash-pipeline (`logstash/pipeline/movingsense.conf`)

- **Input**: `kafka`-plugin op topic `movingsense`, `codec => json` zet de JSON-waarde om naar velden.
  - Eigen `group_id`: Logstash en Spark (S2) zijn aparte consumer groups en krijgen dus elk alle berichten.
  - `consumer_threads => 3`: één thread per partitie van het topic.
  - `auto_offset_reset => earliest`: bij de eerste start wordt ook gelezen wat al op het topic staat; daarna gaat Logstash verder vanaf de opgeslagen offset.
- **Filter**: alleen `date` (`tijdstip` → `@timestamp`) en het verwijderen van Logstash' eigen velden (`@version`, `event.original`). De meting zelf blijft ongewijzigd.
- **Output**: `elasticsearch` met `data_stream => true`.
- De pipeline-map van de course-setup bevat een voorbeeld (`logstash.conf`, topic `Test`). Logstash voegt **alle** `.conf`-bestanden in de pipeline-map samen tot één pipeline; daarom mount de override enkel deze map en blijft `DockerSetup/` ongewijzigd.
