# S2 – MovingSense with Spark Structured Streaming

Generator → Kafka (topic `movingsense`) → **Spark Structured Streaming** (`S2_01`) → **Delta table** `movingsense_zone_avg` → **heatmap** (`S2_02`, folium).

## Table of contents

- [Getting started](#getting-started)
- [S2_01: windowed aggregation](#s2_01-windowed-aggregation)
  - [Config](#config)
  - [EXTRACT: reading Kafka](#extract-reading-kafka)
  - [TRANSFORM: message, zone, window, watermark](#transform-message-zone-window-watermark)
  - [LOAD: Delta](#load-delta)
  - [When is a window in Delta?](#when-is-a-window-in-delta)
  - [Watermark test (`watermark_test = True`)](#watermark-test-watermark_test--true)
- [S2_02: heatmap](#s2_02-heatmap)
  - [Period](#period)
  - [Map](#map)
- [Results](#results)
  - [Assignment settings: 500 bikes, 1 measurement per minute](#assignment-settings-500-bikes-1-measurement-per-minute)
  - [Demo run: 10,000 bikes, 3 measurements per minute](#demo-run-10000-bikes-3-measurements-per-minute)

| File | Contents |
|---|---|
| `S2_01_WINDOWED_AGGREGATION.ipynb` | Streaming job: average per zone, quantity and 5-minute tumbling window, 3-minute watermark, final results to Delta |
| `S2_02_HEATMAP.ipynb` | Reads the Delta table and shows a heatmap on a map per quantity |
| `S2_03_VACUUM.ipynb` | Deletes the files the Delta table no longer uses (see [LOAD: Delta](#load-delta)) |

Storage (relative to the repo root):

| Path | Contents |
|---|---|
| `spark-warehouse/movingsense_zone_avg` | The Delta table |
| `spark-warehouse/_checkpoints/movingsense_zone_avg` | Checkpoint of the streaming job: Kafka offsets and the state of the open windows |

## Getting started

1. Kafka is running (`ElasticSpark/ELK/README.md`, step 1) and the `sparkjupyter` container is running (`DockerSetup/deployDataArchitecture.sh`). Both are in the Docker network `datacomponents`, so Spark reaches Kafka as `kafka:9092`.
2. `folium` is in `DockerSetup/pysparkjupyter/Dockerfile`. Rebuild the container, or one-time: `docker exec sparkjupyter pip install folium`.
3. Optionally start over: `ElasticSpark/reset.sh` (stop the generator and the streaming query first).
4. Start the generator (`ElasticSpark/generator/README.md`).
5. Run `S2_01_WINDOWED_AGGREGATION` up to and including the `#LOAD` cell. The query then keeps running in the background. Status: the second-to-last cell (`stream.isActive`, `stream.lastProgress`). To stop: `stream.stop()` in that cell.
6. After at least ≈ 10 minutes (see [When is a window in Delta?](#when-is-a-window-in-delta)): run `S2_02_HEATMAP` in a second notebook.

## S2_01: windowed aggregation

### Config

| Parameter | Value | Why |
|---|---|---|
| `zone_decimals` | 4 | Zone ≈ 11 m × 7 m ≈ 78 m², within 10–100 m². The assignment mentioned rounding to 3 decimals, which gives ≈ 7,800 m² in Antwerp; the coach confirmed 4 decimals |
| `window_minutes` | 5 | 5-minute tumbling window (assignment) |
| `watermark_minutes` | 3 | Allowed delay (assignment). Make it shorter to test faster |
| `trigger_seconds` | 30 | A micro-batch every 30 s. Clearly shorter than the watermark: the watermark only moves between batches, so with short batches it effectively stays 3 minutes. A window is only final after ≈ 8 minutes (window + watermark); 30 s adds little to that. Without a trigger, Spark starts a new batch as soon as there are messages, live every few seconds with only a handful of rows. Every batch has fixed costs: offsets and commit in the checkpoint, a new state version in RocksDB, querying Kafka. With 30 s this stays limited to 2 batches per minute. The trigger has no effect on the number of data files in Delta: in append mode a batch only writes rows when the watermark closes a window, so once every 5 minutes. Every batch, even an empty one, does make a commit in the Delta log (`_delta_log`). With 30 s that is 2 per minute, without a trigger one per batch |
| `max_offsets_per_trigger` | 3,000,000 | Safety net against extremely large batches. Spark divides this number over the Kafka partitions based on offsets, not time. At a batch boundary the partitions can therefore be minutes apart in `tijdstip`. The watermark follows the partition that is furthest ahead, so rows from the slower partitions are dropped and their windows end up incomplete in Delta. That is why the limit is so high that a normal backfill (7 days with 500 bikes ≈ 1.9 million messages) fits in one batch. With the default state store and 1g, 2,000,000 caused an `OutOfMemoryError`, which is why the state is in RocksDB (see below the table). Live, even with 20,000 bikes, only ≈ 9,000 messages arrive per 30 s |
| `kafka_min_partitions` | 3 | Minimum number of read tasks per batch. By default Spark reads with one task per Kafka partition (3), so 3 has no effect. A higher value splits the offset ranges of a partition over several tasks: useful with more cores than Kafka partitions or for a large backfill batch. This is separate from `shuffle_partitions`, which determines the number of tasks after the `groupBy`. Note: if a Kafka partition is split over several tasks, a zone can end up in several tasks, and the partial aggregation reduces the shuffle less |
| `shuffle_partitions` | 3 | Number of partitions after the `groupBy`. The default (200) is far too many for one local machine. Fixed in the checkpoint: a new value only takes effect after `reset.sh` (or after deleting the checkpoint) |
| `driver_memory` | `1g` | Only works if the JVM is not running yet: restart the kernel after a change |

**State store: RocksDB** (`spark.sql.streaming.stateStore.providerClass`, set when starting the cluster). The state of the open windows is on disk instead of on the JVM heap, so it no longer has to fit within `driver_memory`. Fixed in the checkpoint: a change only takes effect after `reset.sh` (or after deleting the checkpoint).

`debug_mode` and `watermark_test` are set to `False`. The `#DEBUG_CODE` cells write to a temporary memory sink and stop it again, so that they do not affect the actual query.

### EXTRACT: reading Kafka

- `readStream.format("kafka")` on topic `movingsense`.
- `startingOffsets = earliest`: on the first start, Spark also reads the history already on the topic. After that it continues from the offsets in the checkpoint.
- Spark keeps its offsets itself in the checkpoint, not in a Kafka consumer group. Logstash (S1) has its own consumer group. Both therefore get all messages.
- `failOnDataLoss = false`: after `reset.sh` or because of retention, offsets can disappear. Spark then continues instead of stopping.

### TRANSFORM: message, zone, window, watermark

**Fixed schema.** The JSON value is parsed with `from_json` and a fixed `StructType` (`tijdstip` as `Timestamp`, `locatie.lat`/`lon` as `Double`, `grootheid` as `String`, `meetwaarde` as `Double`). A stream cannot infer its schema itself. A message that does not fit gives `null` fields instead of an error. The Kafka key (`zone_key`), `partition` and `kafka_time` are kept for debugging.

**Zone.** `round(lat, 4)` and `round(lon, 4)`. Spark rounds half-up. The generator calculates the Kafka key the same way, so that key and zone always match.

**Tumbling window on event time.** `window("tijdstip", "5 minutes")` groups by the time of the measurement, not by the moment Kafka received the message. A LoRa message that arrives late still falls into the window of its measurement this way. Tumbling: 5-minute windows that do not overlap (`12:00–12:05`, `12:05–12:10`, ...); every measurement counts in exactly one window.

**Watermark of 3 minutes.** `withWatermark("tijdstip", "3 minutes")`:

- Spark keeps track of the largest `tijdstip` it has seen. Watermark = that time − 3 minutes.
- A window is closed as soon as the watermark passes the end of the window. The window `12:00–12:05` therefore closes when a measurement with `tijdstip` ≥ 12:08 arrives.
- A message for a window that is already closed is ignored (`numRowsDroppedByWatermark` per batch, in `stream.lastProgress` for the last batch and in `stream.recentProgress` for the recent batches). A message that is late but for a window that is still open still counts.
- The state of closed windows is removed. Without a watermark, Spark would keep the state of all windows forever.
- The generator sends 3% of the messages 1 to 6 minutes late. Some fall within the watermark, some do not.

**Aggregation.** Per window, `grootheid`, `zone_lat`, `zone_lon`: `avg(meetwaarde)` and `count(*)`. The number of measurements (`n_readings`) is needed in `S2_02` to combine windows correctly, and shows how many measurements an average is based on.

### LOAD: Delta

- `writeStream.format("delta")` with **output mode `append`**. For an aggregation with a watermark, append only writes a window once it is closed, and never again after that. Everything in Delta is therefore final (assignment: "results that are final"). `update` would write intermediate results that change later, and is also not supported by the Delta sink (only `append` and `complete`; updates are only possible via `foreachBatch` with a `MERGE`). `complete` rewrites the whole table every batch and cannot clean up state with a watermark.
- Because every row is final, the Delta table is append-only: no `MERGE` needed.
- **Checkpoint** (`checkpointLocation`): Kafka offsets and the state of the open windows. After a restart, the query continues where it stopped. Together with the Delta transaction log (one commit per batch id), every batch is written exactly once, even if a batch runs again after a crash.
- **Small files.** Every batch that closes windows writes one file per shuffle partition, with all windows that become final in that batch. Live, that is one window per batch, so 3 small files per 5 minutes; during a backfill, one batch closes many windows in the same 3 files. That is why **auto compaction** is enabled (`spark.databricks.delta.autoCompact.enabled`, set when starting the cluster): after a write, Delta merges the small files into larger ones. The replaced files then no longer belong to the table, but stay on disk.
- **`S2_03_VACUUM`** deletes the files the table no longer uses that are older than `retention_hours` (default 168 hours = 7 days, the Delta default). Shorter is possible, but then time travel to older versions is no longer possible. It can run while `S2_01` is running.

Columns of `movingsense_zone_avg`:

| Column | Type | Contents |
|---|---|---|
| `window_start` | timestamp | Start of the window (UTC) |
| `window_end` | timestamp | End of the window (exclusive) |
| `grootheid` | string | `GELUID` / `FIJNSTOF` / `TEMPERATUUR` |
| `zone_lat` | double | Latitude rounded to 4 decimals |
| `zone_lon` | double | Longitude rounded to 4 decimals |
| `avg_meetwaarde` | double | Average of the measurements in that zone and window |
| `n_readings` | long | Number of measurements |

### When is a window in Delta?

- The window `12:00–12:05` closes as soon as a measurement from 12:08 or later arrives. The generator only sends a minute once it is over. After that there are up to 30 s until the next trigger, and the append is only written in the batch after that. So count on 4 to 5 minutes after the end of the window.
- The watermark only moves when new data arrives. If the generator stops, the last windows are not written until messages arrive again.

### Watermark test (`watermark_test = True`)

Shows that the watermark works, while the generator is running live and the query is running:

1. Two test messages are sent to Kafka for a zone outside Antwerp (51.0000 / 4.0000, where the generator never measures):
   - **A**: `tijdstip` 1 minute ago, value 99.9. Its window is still open.
   - **B**: `tijdstip` 15 minutes ago, value 11.1. Its window closed long ago.
2. After 10 minutes (A's window is then closed and written), the test zone is shown from Delta.
3. Expected: only A is in Delta (`avg_meetwaarde` 99.9, `n_readings` 1). B was ignored.
4. The cell adds up `numRowsDroppedByWatermark` over all batches since the test messages were sent. That is at least 1 (B), plus any late messages from the generator itself.
5. The test row is then deleted from Delta again.

Result: test messages sent at 11:37:58 UTC. Only A was in Delta, in the window 11:35–11:40 (`avg_meetwaarde` 99.9, `n_readings` 1). Nothing from B (window 11:20–11:25, value 11.1) was in Delta.

## S2_02: heatmap

### Period

| Parameter | Default | Contents |
|---|---|---|
| `period_end` | `None` | End of the period, `"yyyy-MM-dd HH:mm:ss"` in UTC. `None` = the end of the last window in Delta |
| `period_minutes` | 5 | Length of the period, a multiple of 5. 5 = one window = the assignment's question |
| `zone_decimals` | 4 | Size of a zone on the map. 4 = the zones of `S2_01` (≈ 78 m²). A smaller value makes coarser zones: the 4-decimal zones are then rounded and combined with weights (3 = ≈ 111 m × 70 m ≈ 7,800 m², outside the assignment's 10–100 m²). Larger than 4 is not possible; it cannot get finer than what is in Delta |
| `zone_shape` | `"rectangle"` | How a zone is drawn, see below |

- The Delta table is read as a regular batch, not as a stream. It only contains final windows.
- For a period longer than 5 minutes, the windows are combined per zone with a weighted average: `Σ(avg_meetwaarde · n_readings) / Σ n_readings`. That is exactly the average of all measurements in that period. A plain average of the averages would give a window with 1 measurement the same weight as a window with 10.

### Map

- One map per quantity (folium, on Leaflet). Interactive in the notebook: zoom and pan.
- Colour green → yellow → red, from the lowest to the highest value on that map. The scale is therefore relative per map and per period.
- `zone_shape = "rectangle"`: all zones together as one image, one pixel per zone, with the real size of the zone (zoom in to see the zones). This stays fast, even with tens of thousands of zones. The map is in Web Mercator, so the rows are placed on the Mercator scale. Without that correction the zones shift by 1 to 2 zones.
- `zone_shape = "circle"`: one point per zone with a tooltip (average and number of measurements). Handy for reading values, but slow with many zones.
- Background: `Esri.WorldGrayCanvas` (grey, so the colours stand out). Internet is required: folium loads Leaflet and the background online; without internet the whole map stays empty.
- With 500 bikes in the generator, most zones only have one measurement in 5 minutes. A longer period (`period_minutes`) or more bikes (`N_VEHICLES`) gives a fuller map.

## Results

All maps were made with the map code of `S2_02` (`zone_shape = "rectangle"`: every zone at its real size) and only from the final windows in Delta. Times are in UTC (local time = UTC + 1). Colour: green = lowest, red = highest value on that map.

**Zones on the water?** Here and there a zone seems to lie in the Scheldt or on a salt marsh. That comes from the background map, not from the data. The generator determines land and water with the OpenStreetMap data of `precompute.py` and never measures on water. The background (`Esri.WorldGrayCanvas`) comes from a different source and draws banks and tidal areas (such as the Groot Buitenschoor) slightly differently. A grey OpenStreetMap background would match exactly, but then the maps of the demo run (made on Esri, data no longer available) would look different from the rest.

### Assignment settings: 500 bikes, 1 measurement per minute

The generator with the settings of the assignment and the coach (`N_VEHICLES = 500`, `MEASUREMENTS_PER_MINUTE = 1`) and one day of history (`--backfill-days 1`). Data from 28/10 20:01 UTC; the maps use the period up to 29/10 20:05 UTC. Elasticsearch (S1) contains the same run: for GELUID between 29/10 16:00 and 16:05, Elasticsearch and Spark both count 668 measurements.

#### One 5-minute window (29/10 16:00–16:05, evening rush hour)

The answer to the assignment's question: one quantity, one 5-minute point in time, zones of ≈ 78 m².

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 5 minutes](img/01_5min_pm.png) | ![GELUID, 5 minutes](img/01_5min_noise.png) | ![TEMPERATUUR, 5 minutes](img/01_5min_temperature.png) |

In 5 minutes, 500 bikes measure only ≈ 580 (FIJNSTOF) to ≈ 900 (TEMPERATUUR) times, spread over ≈ 560 to ≈ 870 zones: almost every zone has one measurement, and at the level of the whole city a zone is smaller than one pixel. Zoomed in on the centre, only a few dozen zones remain:

![FIJNSTOF, 5 minutes, zoomed in on the centre](img/01_5min_pm_zoom.png)

The pipeline works (every zone, every window, final in Delta), but with this density one 5-minute window at 78 m² mainly shows where a bike happened to ride. That is why longer periods and coarser zones follow below.

#### Longer periods: 1 hour and 24 hours

Several windows together (weighted average per zone, see [Period](#period)).

| | FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|---|
| **1 hour** (29/10 16:00–17:00) | ![FIJNSTOF, 1 hour](img/02_60min_pm.png) | ![GELUID, 1 hour](img/02_60min_noise.png) | ![TEMPERATUUR, 1 hour](img/02_60min_temperature.png) |
| **24 hours** (28/10 20:05 – 29/10 20:05) | ![FIJNSTOF, 24 hours](img/06_24h_pm.png) | ![GELUID, 24 hours](img/06_24h_noise.png) | ![TEMPERATUUR, 24 hours](img/06_24h_temperature.png) |

In 1 hour ≈ 6,400 to ≈ 9,800 zones, in 24 hours ≈ 70,000 to ≈ 105,000. At 78 m² that stays sparse: even over 24 hours a zone has at most 8 to 10 measurements. At city level the pattern is only vaguely visible (the major roads slightly more yellow). Zoomed in on the centre, 24 hours of FIJNSTOF:

![FIJNSTOF, 24 hours, zoomed in on the centre](img/04_zoom_center_pm.png)

#### Zones at 3 decimals

Lat and lon rounded to 3 decimals (≈ 111 m × 70 m ≈ 7,800 m²). This falls outside the assignment's 10–100 m² and only serves to make the pattern visible. The 4-decimal zones were combined with weights for this. Because of rounding twice, a zone that lies exactly on a boundary can end up in the neighbouring zone, which causes a small shift at the edges.

| | FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|---|
| **5 minutes** (29/10 16:00–16:05) | ![FIJNSTOF, 5 minutes, 3 decimals](img/05_5min_3dec_pm.png) | ![GELUID, 5 minutes, 3 decimals](img/05_5min_3dec_noise.png) | ![TEMPERATUUR, 5 minutes, 3 decimals](img/05_5min_3dec_temperature.png) |
| **24 hours** (28/10 20:05 – 29/10 20:05) | ![FIJNSTOF, 24 hours, 3 decimals](img/07_24h_3dec_pm.png) | ![GELUID, 24 hours, 3 decimals](img/07_24h_3dec_noise.png) | ![TEMPERATUUR, 24 hours, 3 decimals](img/07_24h_3dec_temperature.png) |

Over 5 minutes, coarser zones barely help: there are simply too few measurements (≈ 540 to ≈ 820 zones, still almost one measurement per zone). Over 24 hours, a 3-decimal zone has a median of 4 measurements and the pattern is clear:

- **FIJNSTOF**: high along the Ring, the motorways and in the port, low in the residential areas.
- **GELUID**: the major roads stand out, the neighbourhoods in between are quiet.
- **TEMPERATUUR**: warmer in the centre (heat island), cooler in parks and at the edge. Over 24 hours this also includes the difference between day and night: a zone that was mostly measured at night is colder.

#### Night and rush hour (GELUID, 3 decimals, 3 hours each)

Both maps use **the same colour scale** (30–82 dB), so that they can be compared. In `S2_02` every map has its own scale.

| Night: 29/10 01:00–04:00 | Evening rush hour: 29/10 15:00–18:00 |
|---|---|
| ![GELUID, night](img/03_noise_night.png) | ![GELUID, evening rush hour](img/03_noise_rush_hour.png) |

At night few bikes are riding (1,679 measurements in 3 hours compared to 21,822 in the rush hour): a few scattered zones, all green. In the rush hour the whole city is covered and the major roads are loud.

### Demo run: 10,000 bikes, 3 measurements per minute

Not the assignment's settings (500 bikes, 1 measurement per minute), but 60 times as many measurements. This shows that the pipeline correctly recovers the generator's spatial and temporal pattern. Data from 28/10 12:50 to 29/10 13:20 UTC. Elasticsearch (S1) contains the same run: for GELUID between 16:00 and 16:05, Elasticsearch and Spark both count 42,599 measurements.

#### One 5-minute window (28/10 16:00–16:05, evening rush hour)

What the assignment asks for: one quantity, one 5-minute point in time, zones of ≈ 78 m².

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 5 minutes](img/demo/01_5min_pm.png) | ![GELUID, 5 minutes](img/demo/01_5min_noise.png) | ![TEMPERATUUR, 5 minutes](img/demo/01_5min_temperature.png) |

At the level of the whole city a zone is smaller than one pixel: despite ≈ 40,000 zones per quantity you only see scattered points. Zoomed in on the centre, the zones become visible. They lie along the streets where bikes ride, and never on the Scheldt:

![FIJNSTOF, 5 minutes, zoomed in on the centre](img/demo/01_5min_pm_zoom.png)

#### One hour (28/10 16:00–17:00)

Twelve windows together (weighted average per zone, see [Period](#period)). The spatial pattern becomes clear:

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 1 hour](img/demo/02_60min_pm.png) | ![GELUID, 1 hour](img/demo/02_60min_noise.png) | ![TEMPERATUUR, 1 hour](img/demo/02_60min_temperature.png) |

- **FIJNSTOF**: high along the Ring, the motorways and in the port, low in the residential areas.
- **GELUID**: the major roads stand out, the neighbourhoods in between are quiet.
- **TEMPERATUUR**: the heat island in the centre, cooler in parks and at the edge.

Zoomed in on the centre, zones of ≈ 78 m²:

![FIJNSTOF, 1 hour, zoomed in on the centre](img/demo/04_zoom_center_pm.png)

#### Night and rush hour (GELUID, 1 hour each)

Both maps use **the same colour scale** (30–90 dB), so that they can be compared. In `S2_02` every map has its own scale.

| Night: 29/10 02:00–03:00 | Evening rush hour: 28/10 16:00–17:00 |
|---|---|
| ![GELUID, night](img/demo/03_noise_night.png) | ![GELUID, evening rush hour](img/demo/03_noise_rush_hour.png) |

At night few bikes are riding (≈ 27,000 zones with a measurement compared to ≈ 388,000 in the rush hour) and it is quiet everywhere. In the rush hour the major roads are loud.

#### Zones at 3 decimals (28/10 16:00–16:05)

The same 5-minute window, but with coarser zones: lat and lon rounded to 3 decimals (≈ 111 m × 70 m ≈ 7,800 m²). This falls outside the assignment's 10–100 m² and only serves as an illustration. The 4-decimal zones were combined with weights for this. Because of rounding twice, a zone that lies exactly on a boundary can end up in the neighbouring zone, which causes a small shift at the edges.

| FIJNSTOF | GELUID | TEMPERATUUR |
|---|---|---|
| ![FIJNSTOF, 3 decimals](img/demo/05_5min_3dec_pm.png) | ![GELUID, 3 decimals](img/demo/05_5min_3dec_noise.png) | ![TEMPERATUUR, 3 decimals](img/demo/05_5min_3dec_temperature.png) |

With ≈ 2 measurements per zone instead of 1, the pattern is already clear after 5 minutes. On FIJNSTOF a hotspot at the Kennedy tunnel stands out: a temporary event of the generator (traffic jam or construction site).
