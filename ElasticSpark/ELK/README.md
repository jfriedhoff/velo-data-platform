# S1 – MovingSense with the ELK stack

Generator → Kafka (topic `movingsense`) → **Logstash** → **Elasticsearch** (data stream `metrics-movingsense-default`) → **Kibana**.

| File | Contents |
|---|---|
| `docker-compose.logstash.yml` | Override on `DockerSetup/elk_kafka/docker-compose.yml`: Logstash runs the pipeline from this folder |
| `logstash/pipeline/movingsense.conf` | Logstash pipeline Kafka → Elasticsearch |
| `elasticsearch/index_template.json` | Index template with predefined mappings |
| `elasticsearch/install_index_template.sh` | Installs the template and creates the data stream |
| `queries/*.json` | Elasticsearch queries (DSL) for the analysis questions |
| `kibana/movingsense_saved_objects.ndjson` | Kibana export: data view, Lens (question 1), map (question 2), dashboard |
| `kibana/import_saved_objects.sh` | Imports that export into Kibana |

## Getting started

One-time: add `127.0.0.1 kafka` to `/etc/hosts` (Kafka advertises itself as `kafka:9092`, so the generator on the host must be able to resolve that name).

```bash
cd DockerSetup/elk_kafka
COMPOSE="docker compose -f docker-compose.yml -f ../../ElasticSpark/ELK/docker-compose.logstash.yml"

# 1. Elasticsearch, Kibana and Kafka (not Logstash yet: define the mappings first)
$COMPOSE up -d --build elasticsearch kibana kafka

# 2. Index template + data stream, as soon as http://localhost:9200 responds
../../ElasticSpark/ELK/elasticsearch/install_index_template.sh

# 3. Logstash
$COMPOSE up -d --build logstash

# 4. Generator (S1 and S2, see ElasticSpark/generator): first 7 days of history, then live
python ../../ElasticSpark/generator/generator.py --fast-backfill   # without --fast-backfill = live only
```

The `setup` service from the course README is not needed: `elasticsearch.yml` sets `xpack.security.enabled: false`, so there are no users or passwords.

Checks:

```bash
curl -s 'localhost:9200/_data_stream/metrics-movingsense-default?pretty'   # status GREEN, template movingsense
curl -s 'localhost:9200/metrics-movingsense-default/_count'
docker logs elk_kafka-logstash-1 2>&1 | grep 'Adding newly assigned partitions'  # 3 consumer threads, 1 partition each
curl -s 'localhost:9200/metrics-movingsense-default/_mapping?pretty'           # mapping from the index template
```

### Inspecting the document as Logstash sends it

```bash
curl -s 'localhost:9200/metrics-movingsense-default/_search?size=1&filter_path=hits.hits._source&pretty'
```

- Elasticsearch stores the JSON that Logstash sends unchanged in `_source`; the mapping only determines how the fields are indexed. `filter_path=hits.hits._source` leaves out the search metadata.
- You see the measurement as the generator sends it (`tijdstip`, `locatie` as `{lat, lon}`, `grootheid`, `meetwaarde`), extended by Logstash with `@timestamp` and the `data_stream` object (`type`, `dataset`, `namespace`).
- The JSON view of a document in Kibana Discover does **not** show `_source`, but the fields as Elasticsearch returns them (`fields` API):
  - every value is a list (`"grootheid": ["FIJNSTOF"]`), because a field in Elasticsearch can have multiple values;
  - nested fields are shown with their full name (`data_stream.dataset`), as they are indexed;
  - `locatie` is shown as a GeoJSON point with **longitude first, then latitude** (`"coordinates": [4.38, 51.18]`), the reverse of `{lat, lon}`.

### Starting over

A generator run with history sends new random values for a period that may already be in Elasticsearch; without a reset you get duplicate measurements. `ElasticSpark/reset.sh` empties the Kafka topic and the Spark table, but not Elasticsearch. Stop the generator and run from the repo root:

```bash
ElasticSpark/reset.sh
curl -s -X DELETE 'localhost:9200/_data_stream/metrics-movingsense-default'
ElasticSpark/ELK/elasticsearch/install_index_template.sh
```

- The index template stays in place; so even if Logstash recreates the data stream itself, it gets the right mappings.
- Logstash does not need a restart: its stored offsets no longer exist in the new topic, so it falls back to `auto_offset_reset => earliest` and reads the new topic from the beginning.

## Design decisions

### Data stream, not a time series data stream (TSDS)

The assignment leaves the choice between a time series index and a data stream. We chose a regular **data stream**:

- A data stream is made for append-only time series: every document has a `@timestamp`, writes always go to the current backing index, and old backing indices can later be cleaned up via rollover/ILM.
- A **TSDS** (`index.mode: time_series`) rejects documents whose `@timestamp` falls outside the time window of the write index (by default a few hours back). The generator sends several days of history at startup and LoRa messages arrive late: those would be rejected.
- In a TSDS, the document `_id` is derived from the dimension fields + `@timestamp`. A `geo_point` cannot be a dimension, so two measurements of the same quantity in the same second at a different location would collide, unless we add an extra zone field. That goes against "store the messages in the format in which they arrive".

Name: `metrics-movingsense-default` follows the Elastic scheme `<type>-<dataset>-<namespace>`. Type `metrics` because these are numeric sensor measurements, not log lines.

### Index template (`elasticsearch/index_template.json`)

The template is installed **before** Logstash writes the first message, so that Elasticsearch does not guess the types itself (dynamic mapping would see `locatie` as an object with two `float` fields instead of a geo_point, and `grootheid` as `text` + `keyword`).

| Field | Type | Why |
|---|---|---|
| `@timestamp` | `date` | Required for a data stream; Logstash copies `tijdstip` here |
| `tijdstip` | `date` | The measurement time as it arrives (ISO 8601 with time zone) |
| `locatie` | `geo_point` | `{lat, lon}` from the message; needed for `geo_distance` (perimeter) and `geotile_grid` (heatmap) and for Kibana Maps |
| `grootheid` | `keyword` | Fixed values `GELUID` / `FIJNSTOF` / `TEMPERATUUR`: exact filtering and grouping, no full text |
| `meetwaarde` | `scaled_float` (factor 100) | Numeric measurement for `avg`, always 2 decimals. Stored as an integer × 100, so 10.11 stays exactly 10.11. With `float`, `avg` over measurements of exactly 10.11 returned `10.109999656677246` |
| `tags` | `keyword` | Set by Logstash on an error, e.g. `_dateparsefailure` |
| `data_stream.*` | `constant_keyword` | Added by Logstash; the same value everywhere, costs no storage |

- `"dynamic": false`: unexpected fields are not indexed (but are kept in `_source`), so the mapping does not grow unnoticed. `strict` would reject such messages and therefore lose measurements.
- `tags` *is* mapped: if `tijdstip` cannot be parsed, the document gets the processing time as `@timestamp` and the tag `_dateparsefailure`. That way such documents can be found (`tags: _dateparsefailure`) instead of silently sitting at the wrong time.
- `"priority": 500`: Elasticsearch has built-in templates for `metrics-*-*` (priority 100). Only one template applies per index, so ours needs a higher priority.
- 1 primary shard, 0 replicas: there is one Elasticsearch node, so a replica could never be assigned (the cluster would stay `yellow`).
- Changing the mapping: an existing backing index does not change along. After reinstalling the template, `POST metrics-movingsense-default/_rollover` gives the data stream a new backing index with the new mapping; the old data stays. This is how `meetwaarde` (`float` → `scaled_float`) and `tags` were introduced on 27/10.
- The template is installed with a script and not by Logstash: with `data_stream => true`, the Logstash output does not allow its own template options.

### Logstash pipeline (`logstash/pipeline/movingsense.conf`)

- **Input**: `kafka` plugin on topic `movingsense`; `codec => json` turns the JSON value into fields.
  - Own `group_id`: Logstash and Spark (S2) are separate consumer groups and therefore each get all messages.
  - `consumer_threads => 3`: one thread per partition of the topic.
  - `auto_offset_reset => earliest`: on the first start, whatever is already on the topic is read too; after that, Logstash continues from the stored offset.
- **Filter**: only `date` (`tijdstip` → `@timestamp`) and removing Logstash's own fields (`@version` and the whole `event` object, in which Logstash puts e.g. `event.original`). The measurement itself stays unchanged.
- **Output**: `elasticsearch` with `data_stream => true`.
- The pipeline folder of the course setup contains an example (`logstash.conf`, topic `Test`). Logstash merges **all** `.conf` files in the pipeline folder into one pipeline; that is why the override mounts only this folder and `DockerSetup/` stays unchanged.

## Analysis questions: Elasticsearch queries (`queries/`)

Both queries filter first (in `bool.filter`: no relevance score, the result is cached) and then calculate the average with an aggregation. `"size": 0`: we only need the aggregations, not individual documents.

Run with curl (from the repo root):

```bash
curl -s -H 'Content-Type: application/json' 'localhost:9200/metrics-movingsense-default/_search?pretty' \
-d @ElasticSpark/ELK/queries/q1_quantity_over_time_at_coordinate.json
```

or in Kibana → Dev Tools: `GET metrics-movingsense-default/_search` with the contents of the file as the body.

### Question 1: one quantity over time at one coordinate (`q1_quantity_over_time_at_coordinate.json`)

There is (almost) never a measurement at exactly one coordinate, so we use a perimeter.

- **Filter:** `term` on the quantity (`GELUID`), `geo_distance` of 100 m around the coordinate (Groenplaats, 51.2189 / 4.4011), `range` on the last 7 days.
- **Aggregation:** `date_histogram` with one bucket per hour (in Belgian time) = one point in time; inside it, `avg` of `meetwaarde`.
- To adjust: `grootheid`, `lat`/`lon`, `distance` and `fixed_interval`. `now-7d` is relative: the query works after every reset without changes.
- Perimeter/interval trade-off: a smaller perimeter or shorter interval is more local, but with 500 bikes there would be ~0 measurements per bucket. 100 m and 1 hour already give only 1 to 3 measurements per hour (see test result). The result contains the `doc_count` per bucket, which shows how thin a bucket is.

### Question 2: heatmap of one quantity for one 5-minute point in time (`q2_heatmap_quantity_5_minutes.json`)

- **Filter:** `term` on the quantity (`FIJNSTOF`) and a 5-minute `range`: `now-12m` to `now-7m`. The generator only sends each minute after it has ended, and LoRa messages arrive up to 6 minutes after that minute; a window that ended 7 minutes ago is therefore complete.
- The window is relative, so the query works after every reset as long as the generator is running live. For the comparison with Spark (tumbling windows on multiples of 5 minutes), replace it with a fixed window, e.g. `"gte": "2026-10-27T10:00:00+01:00", "lt": "2026-10-27T10:05:00+01:00"`.
- **Aggregation:** `geotile_grid` with precision 22 and inside it `avg` of `meetwaarde`: one bucket per zone with the average value. The bucket key `22/x/y` is the map tile (zoom level/column/row).
- **Resolution:** a tile at zoom level z is 40,075 km / 2^z wide at the equator, times cos(latitude). At 51.2° (cos = 0.626):

  | Grid | Cell in Antwerp | Area | 10–100 m²? |
  |---|---|---|---|
  | `geotile_grid` 21 | 12.0 m × 12.0 m | ≈ 143 m² | too large |
  | **`geotile_grid` 22** | **6.0 m × 6.0 m** | **≈ 36 m²** | **yes (chosen)** |
  | `geotile_grid` 23 | 3.0 m × 3.0 m | ≈ 9 m² | too small |
  | `geohash_grid` 8 | 19.1 m × 23.9 m | ≈ 457 m² | too large |
  | `geohash_grid` 9 | 4.8 m × 3.0 m | ≈ 14 m² | yes |

  `geotile_grid` 22 is closest to the Spark zone and has square cells, which also match the map tiles of Kibana Maps.
- Spark (S2) rounds to 4 decimals (≈ 11 m × 7 m ≈ 78 m², confirmed by the coach). Elasticsearch has no grid that matches it exactly; `geotile_grid` 22 is the closest built-in grid within 10–100 m². That is a point of difference in the S1/S2 comparison.

### Test result (27/10, generator with 1 day of history, 500 bikes)

| Query | Duration | Measurements | Buckets |
|---|---|---|---|
| Question 1 | 54–228 ms | 29–78 (GELUID, 100 m around Groenplaats, 24 h) | 24–25 hours, 1 to 3 measurements per hour |
| Question 2 | 36–162 ms | 326–375 (FIJNSTOF, 5 min) | 318–373 zones |

Two runs (every generator run is random).

Empty hours in question 1 fall mostly in the evening and at night (e.g. 20:00, 21:00, 00:00–04:00), when few bikes are riding; with so few measurements, an hour during the day can be empty too (09:00 in the second run).

With 500 bikes the data is thin: in the heatmap there is almost always only one measurement per zone, so the "average" is usually a single value. More bikes in the generator (`N_VEHICLES`) make both analyses more meaningful.

## Analysis questions: Kibana (`kibana/`)

Import (Kibana at http://localhost:5601): `ElasticSpark/ELK/kibana/import_saved_objects.sh`. Then: Dashboards → **MovingSense - Analysis questions (S1)**.

| Object | Id | Contents |
|---|---|---|
| Data view | `movingsense` | `metrics-movingsense-*`, time field `@timestamp` |
| Lens | `movingsense-q1` | Question 1 |
| Map | `movingsense-q2` | Question 2: overview in squares (zoom 11–13) and zones of ≈ 36 m² (zoom 14) |
| Dashboard | `movingsense-dashboard` | Both questions together |

### Question 1: Lens line chart

- Same filters as the DSL query: KQL `grootheid : "GELUID"` and a custom filter (Query DSL) `geo_distance` 100 m around Groenplaats; `@timestamp` per hour.
- Left axis: average measured value (dB). Right axis: number of measurements per hour, so you can see how many measurements each average is based on. Hours without measurements are gaps in the line.
- The filter label shows "Warning": this is how Kibana marks a custom DSL filter that was written by hand into a saved object. The filter is applied: the chart shows at most 9 measurements per hour, just like the DSL query (77 measurements in 24 h), compared to 89,520 GELUID measurements in all of Antwerp.

### Question 2: map with two layers, switching by zoom level

Both layers are of the type *Clusters* (`ES_GEO_GRID` on `locatie`): the same `geotile_grid` + `avg` as the DSL query, with filter `grootheid : "FIJNSTOF"` and time window `now-12m` to `now-7m`. Colour = average measured value (yellow → red). The map opens at zoom 11 and can zoom between 11 and 14.

| Zoom | Layer | Resolution | Precision | Cell in Antwerp | Display |
|---|---|---|---|---|---|
| 11 | Overview | Most fine (+4) | 15 | ≈ 766 m | squares |
| 12 | Overview | Most fine (+4) | 16 | ≈ 383 m | squares |
| 13 | Overview | Most fine (+4) | 17 | ≈ 192 m | squares |
| **14** | **Analysis question** | **Super fine (+8)** | **22** | **≈ 6 m × 6 m ≈ 36 m²** | **points** |

- **Analysis question (zoom 14).** Only this layer answers the question (resolution between 10 and 100 m²). For each map tile at zoom z, Kibana requests a `geotile_grid` with precision z + delta (Coarse +2, Fine +3, Most fine +4, Super fine +8; that is how it is in the Kibana source code). At zoom 14 with *Super fine*, that is 14 + 8 = 22. At zoom 13 it would be 21 (≈ 143 m², too large), at zoom 15 it would be 23 (≈ 9 m², too small); that is why the map cannot go beyond 14 and this layer is only visible at 14.
  - A panel ~1400 px wide shows about 4 km at zoom 14. The data covers all of Antwerp: **pan the map** to see other neighbourhoods.
  - At zoom 14, a 6 m cell is only 2 pixels wide (a map tile of ≈ 1,530 m is drawn as 512 px; measured in the vector tile from `_mvt`). Every cell is therefore drawn as a **point at the cell centre** (display "points" instead of "grid"); the aggregation stays per 36 m² cell.
- **Overview (zoom 11–13).** Shows the whole city as real squares, so the pattern can be read at a glance. This layer does not answer the analysis question (the squares are much larger than 100 m²); it is an extra overview.
  - With *Most fine*, a square is 32 px wide at every zoom level; the zoom level therefore determines how many metres a square is. The city including the port is ≈ 19 km × 26 km and only fits in the panel at zoom 11.
  - Precision = zoom level rounded up + 4. At an intermediate zoom level (e.g. 11.5) you therefore already get the squares of zoom 12.
  - Measured with 10,000 bikes and 6 measurements per minute (30/10 16:00–16:05 UTC): 399 / 1,402 / 4,866 squares at zoom 11 / 12 / 13, with a median of 137 / 40 / 11 measurements per square. At zoom 14, 93% of the cells have only one measurement. With the assignment's settings (500 bikes, 1 measurement per minute) there were 185 squares at zoom 11 with a median of 2 measurements.
  - Kibana calculates the colour range in the legend (≈ 5–27) from the individual measurements, not from the averages per square. The averages per square are closer together, so the squares differ less in colour than the points at zoom 14.
- **Things to watch out for when changing the map:**
  - Kibana only uses vector tiles (`MVT_VECTOR`) with *Super fine*; with Coarse, Fine and Most fine, a grid layer is a `GEOJSON_VECTOR` layer (one search over the map view instead of one per tile). A layer stored in the saved object as `MVT_VECTOR` with *Most fine* shows the borders of the squares but no colour: the colour scale then looks for the field `avg_of_meetwaarde`, while the tiles contain `avg_of_meetwaarde.value`.
  - The map library (MapLibre) hides a layer from its `maxZoom` onwards. The point layer is therefore set to zoom 14–24 (the map itself does not go beyond 14) and the overview layer to 11–13.99. With 14–14 the point layer would never be visible.
- Kibana's *Heat map* layer type was not used: it shows density (count or sum), not the average per zone.
- The base map comes from the Elastic Maps Service (internet required). Without internet the points and squares stay visible, just without streets.

### Screenshots

All screenshots with explanations are in [`img/README.md`](img/README.md). They show the same data as the S2 images, so that a real comparison is possible (see [`../COMPARISON.md`](../COMPARISON.md)).

| Question 1: GELUID over time around Groenplaats | Question 2: FIJNSTOF heatmap, 5 minutes |
|---|---|
| ![Question 1](img/q1_noise_over_time_groenplaats.png) | ![Question 2](img/q2_heatmap_pm_5min.png) |

### Dashboard

By default the dashboard uses "Last 24 hours" (for question 1). The map panel has its own time range (`now-12m` to `now-7m`), visible as a badge on the panel, so that the heatmap always covers 5 minutes. The panel opens at zoom 11 with the overview of the city; zoom in to 14 for the zones of the analysis question.

The screenshots were taken before the Kibana objects were translated to English, so the titles and axis labels in them are still in Dutch.
