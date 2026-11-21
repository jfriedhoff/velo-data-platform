# MovingSense – IoT time series with Elasticsearch and Spark Structured Streaming

Velo bikes with sensors measure noise, particulate matter and temperature in Antwerp. A generator sends the measurements to Kafka. Two approaches then process the same messages:

- **S1 (Romeo Weyns):** Logstash → Elasticsearch → Kibana
- **S2 (Jonas Friedhoff):** Spark Structured Streaming → Delta → heatmap

```
                                  ┌─> Logstash ─> Elasticsearch (data stream) ─> Kibana        (S1)
Generator ─> Kafka (movingsense) ─┤
                                  └─> Spark Structured Streaming ─> Delta ─> folium heatmap    (S2)
```

This page is the starting point. The details are in the README of each folder.

The message fields and quantity values are Dutch, as specified by the assignment: `tijdstip` (timestamp), `locatie` (location), `grootheid` (quantity), `meetwaarde` (measured value), with the quantities `GELUID` (noise), `FIJNSTOF` (particulate matter) and `TEMPERATUUR` (temperature).

## Table of contents

1. [Folders](#1-folders)
2. [Requirements and where to find them](#2-requirements-and-where-to-find-them)
3. [Getting started](#3-getting-started)
4. [Starting over](#4-starting-over)

## 1. Folders

| Folder / file | Who | Contents |
|---|---|---|
| [`generator/`](generator/README.md) | S1 and S2 | Python generator (no Spark): bikes riding around Antwerp, spatial and temporal pattern, late and lost LoRa messages, Kafka key and partitioning |
| [`ELK/`](ELK/README.md) | S1 | Logstash pipeline, index template with fixed mappings, Elasticsearch queries (DSL), Kibana export (`.ndjson`), screenshots |
| [`SparkStreaming/`](SparkStreaming/README.md) | S2 | Streaming job (5-minute tumbling window, 3-minute watermark, Delta), heatmap notebook, VACUUM, results and screenshots |
| [`COMPARISON.md`](COMPARISON.md) | S1 and S2 | Comparison of both approaches: similarities, differences, pros and cons |
| [`DEMOS.ipynb`](DEMOS.ipynb) | S1 and S2 | Shows with our data why the zone is the Kafka key and not the quantity |
| [`reset.sh`](reset.sh) | S1 and S2 | Empties the Kafka topic, the Delta table and the checkpoint |

## 2. Requirements and where to find them

| Requirement | Where |
|---|---|
| Python generator with realistic measurements in Antwerp | [`generator/generator.py`](generator/generator.py), [Spatial and temporal pattern](generator/README.md#spatial-and-temporal-pattern) |
| Logical spatial and temporal pattern | [`generator/README.md`](generator/README.md#measured-value-per-quantity), maps in [`SparkStreaming/README.md`](SparkStreaming/README.md#results) |
| Measurements logically partitioned on the Kafka topic | [Kafka: key and partitioning](generator/README.md#kafka-key-and-partitioning), [`DEMOS.ipynb`](DEMOS.ipynb) |
| Logstash reads Kafka and writes to Elasticsearch | [`ELK/logstash/pipeline/movingsense.conf`](ELK/logstash/pipeline/movingsense.conf), [Logstash pipeline](ELK/README.md#logstash-pipeline-logstashpipelinemovingsenseconf) |
| Index mappings defined up front | [`ELK/elasticsearch/index_template.json`](ELK/elasticsearch/index_template.json), [Index template](ELK/README.md#index-template-elasticsearchindex_templatejson) |
| Analysis questions via Elasticsearch aggregations | [`ELK/queries/`](ELK/queries/), [Analysis questions: Elasticsearch queries](ELK/README.md#analysis-questions-elasticsearch-queries-queries) |
| Analysis questions visualised in Kibana | [`ELK/kibana/movingsense_saved_objects.ndjson`](ELK/kibana/movingsense_saved_objects.ndjson), [Analysis questions: Kibana](ELK/README.md#analysis-questions-kibana-kibana), [`ELK/img/`](ELK/img/README.md) |
| Spark reads the stream from Kafka with 5-minute tumbling windows and a 3-minute watermark | [`S2_01_WINDOWED_AGGREGATION.ipynb`](SparkStreaming/S2_01_WINDOWED_AGGREGATION.ipynb), [S2_01: windowed aggregation](SparkStreaming/README.md#s2_01-windowed-aggregation) |
| Final results to a Delta table | [LOAD: Delta](SparkStreaming/README.md#load-delta) (append mode) |
| Heatmap on a map from a separate notebook | [`S2_02_HEATMAP.ipynb`](SparkStreaming/S2_02_HEATMAP.ipynb), [S2_02: heatmap](SparkStreaming/README.md#s2_02-heatmap) |
| Comparison of S1 and S2 | [`COMPARISON.md`](COMPARISON.md) |

## 3. Getting started

The order in short. The commands are in the README of each folder.

1. **One-time:** `127.0.0.1 kafka` in the hosts file, and install the generator's Python packages ([generator/README.md](generator/README.md#getting-started)).
2. Start **Elasticsearch, Kibana and Kafka**, then install the index template, and only then start Logstash ([ELK/README.md](ELK/README.md#getting-started)). The template must exist before the first message, otherwise Elasticsearch guesses the types.
3. Import the **Kibana objects**: [`ELK/kibana/import_saved_objects.sh`](ELK/kibana/import_saved_objects.sh) ([Analysis questions: Kibana](ELK/README.md#analysis-questions-kibana-kibana)).
4. Start the **Spark container** with [`DockerSetup/deployDataArchitecture.sh`](../DockerSetup/deployDataArchitecture.sh) ([SparkStreaming/README.md](SparkStreaming/README.md#getting-started)). It is in the same Docker network (`datacomponents`) as Kafka.
5. Start the **generator**, e.g. `python ElasticSpark/generator/generator.py --fast-backfill` (7 days of history, then live, see [generator/README.md](generator/README.md#getting-started)).
6. Run **[`S2_01_WINDOWED_AGGREGATION`](SparkStreaming/S2_01_WINDOWED_AGGREGATION.ipynb)** up to and including `#LOAD`. The query keeps running in the background.
7. After ≈ 10 minutes: **[`S2_02_HEATMAP`](SparkStreaming/S2_02_HEATMAP.ipynb)** for the map, and Kibana → Dashboards → *MovingSense - Analysis questions (S1)*.

Logstash and Spark read the same topic independently of each other: Logstash with its own consumer group, Spark with the offsets in its checkpoint. Both therefore get all messages.

Internet is required for the background maps: Kibana uses the Elastic Maps Service, folium loads Leaflet and `Esri.WorldGrayCanvas` online.

## 4. Starting over

Every generator run with history sends new values for a period that may already be stored. First stop the generator and the Spark query, then:

- [`reset.sh`](reset.sh): Kafka topic, Delta table and checkpoint.
- Elasticsearch separately: delete the data stream and reinstall the index template ([ELK/README.md](ELK/README.md#starting-over)).
