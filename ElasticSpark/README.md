# MovingSense – IoT-tijdreeksen met Elasticsearch en Spark Structured Streaming

Velo-fietsen met sensoren meten geluid, fijnstof en temperatuur in Antwerpen. Een generator stuurt de metingen naar Kafka. Daarna verwerken twee aanpakken dezelfde berichten:

- **S1 (Romeo Weyns):** Logstash → Elasticsearch → Kibana
- **S2 (Jonas Friedhoff):** Spark Structured Streaming → Delta → heatmap

```
                                  ┌─> Logstash ─> Elasticsearch (data stream) ─> Kibana        (S1)
Generator ─> Kafka (movingsense) ─┤
                                  └─> Spark Structured Streaming ─> Delta ─> folium-heatmap    (S2)
```

Deze pagina is het startpunt. De details staan in de README van elke map.

## Inhoudstafel

1. [Mappen](#1-mappen)
2. [Opdracht en waar het staat](#2-opdracht-en-waar-het-staat)
3. [Opstarten](#3-opstarten)
4. [Opnieuw beginnen](#4-opnieuw-beginnen)

## 1. Mappen

| Map / bestand | Wie | Inhoud |
|---|---|---|
| [`generator/`](generator/README.md) | S1 en S2 | Python-generator (geen Spark): fietsen die rondrijden in Antwerpen, ruimtelijk en temporeel patroon, late en verloren LoRa-berichten, Kafka-sleutel en partitionering |
| [`ELK/`](ELK/README.md) | S1 | Logstash-pipeline, index template met vaste mappings, Elasticsearch-queries (DSL), Kibana-export (`.ndjson`), screenshots |
| [`SparkStreaming/`](SparkStreaming/README.md) | S2 | Streamingjob (tumbling window van 5 minuten, watermark van 3 minuten, Delta), heatmap-notebook, VACUUM, resultaten en screenshots |
| [`VERGELIJKING.md`](VERGELIJKING.md) | S1 en S2 | Vergelijking van beide aanpakken: gelijkenissen, verschillen, voor- en nadelen |
| [`DEMOS.ipynb`](DEMOS.ipynb) | S1 en S2 | Toont met onze data waarom de zone de Kafka-sleutel is en niet de grootheid |
| [`reset.sh`](reset.sh) | S1 en S2 | Maakt het Kafka-topic, de Delta-tabel en de checkpoint leeg |

## 2. Opdracht en waar het staat

| Vereiste | Waar |
|---|---|
| Python-generator met realistische metingen in Antwerpen | `generator/generator.py`, [Ruimtelijk en temporeel patroon](generator/README.md#ruimtelijk-en-temporeel-patroon) |
| Logisch, ruimtelijk en temporeel patroon | [`generator/README.md`](generator/README.md#meetwaarde-per-grootheid), kaarten in [`SparkStreaming/README.md`](SparkStreaming/README.md#resultaten) |
| Metingen logisch gepartitioneerd op het Kafka-topic | [Kafka: sleutel en partitionering](generator/README.md#kafka-sleutel-en-partitionering), `DEMOS.ipynb` |
| Logstash leest Kafka en schrijft naar Elasticsearch | `ELK/logstash/pipeline/movingsense.conf` |
| Indexmappings vooraf vastgelegd | `ELK/elasticsearch/index_template.json` |
| Analysevragen via Elasticsearch-aggregaties | `ELK/queries/` |
| Analysevragen gevisualiseerd in Kibana | `ELK/kibana/movingsense_saved_objects.ndjson`, `ELK/img/` |
| Spark leest de stream van Kafka met tumbling windows van 5 minuten en een watermark van 3 minuten | `SparkStreaming/S2_01_WINDOWED_AGGREGATION.ipynb` |
| Definitieve resultaten naar een Delta-tabel | `S2_01`, cel `#LOAD` (append mode) |
| Heatmap op een kaart uit een andere notebook | `SparkStreaming/S2_02_HEATMAP.ipynb` |
| Vergelijking S1 en S2 | `VERGELIJKING.md` |

## 3. Opstarten

De volgorde in het kort. De commando's staan in de README van elke map.

1. **Eenmalig:** `127.0.0.1 kafka` in het hosts-bestand, en de Python-pakketten van de generator installeren ([generator/README.md](generator/README.md#opstarten)).
2. **Elasticsearch, Kibana en Kafka** starten, daarna de index template installeren, en pas dan Logstash starten ([ELK/README.md](ELK/README.md#opstarten)). De template moet er zijn voor het eerste bericht, anders raadt Elasticsearch de types.
3. **Kibana-objecten** importeren: `ELK/kibana/import_saved_objects.sh`.
4. **Spark-container** starten met `DockerSetup/deployDataArchitecture.sh`. Die zit in hetzelfde Docker-netwerk (`datacomponents`) als Kafka.
5. **Generator** starten, bv. `python ElasticSpark/generator/generator.py --fast-backfill` (7 dagen historiek, dan live).
6. **`S2_01_WINDOWED_AGGREGATION`** uitvoeren tot en met `#LOAD`. De query blijft op de achtergrond draaien.
7. Na ≈ 10 minuten: **`S2_02_HEATMAP`** voor de kaart en Kibana → Dashboards → *MovingSense - Analysevragen (S1)*.

Logstash en Spark lezen hetzelfde topic onafhankelijk van elkaar: Logstash met een eigen consumer group, Spark met de offsets in zijn checkpoint. Beide krijgen dus alle berichten.

Internet is nodig voor de achtergrondkaarten: Kibana gebruikt de Elastic Maps Service, folium laadt Leaflet en `Esri.WorldGrayCanvas` online.

## 4. Opnieuw beginnen

Elke generatorrun met historiek stuurt nieuwe waarden voor een periode die al opgeslagen kan zijn. Stop eerst de generator en de Spark-query, dan:

- `ElasticSpark/reset.sh`: Kafka-topic, Delta-tabel en checkpoint.
- Elasticsearch apart: de data stream verwijderen en de template opnieuw installeren ([ELK/README.md](ELK/README.md#opnieuw-beginnen)).
