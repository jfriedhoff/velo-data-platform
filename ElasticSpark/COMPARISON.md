# Comparison of S1 (ELK) and S2 (Spark Structured Streaming)

S1 and S2 process the same MovingSense measurements into a heatmap per quantity, with a different approach. This document puts both solutions side by side: similarities, differences, pros and cons, and what we measured and experienced ourselves.

## Table of contents

1. [Overview](#1-overview)
2. [Similarities](#2-similarities)
3. [Differences per aspect](#3-differences-per-aspect)
4. [Pros and cons](#4-pros-and-cons)
5. [What we saw ourselves](#5-what-we-saw-ourselves)
6. [When to use which approach](#6-when-to-use-which-approach)
7. [Conclusion](#7-conclusion)

## 1. Overview

```
                                  ┌─> Logstash ─> Elasticsearch (data stream) ─> Kibana        (S1)
Generator ─> Kafka (movingsense) ─┤
                                  └─> Spark Structured Streaming ─> Delta ─> folium heatmap    (S2)
```

| | S1: ELK | S2: Spark Structured Streaming |
|---|---|---|
| Reading from Kafka | Logstash, Kafka input, consumer group `logstash_movingsense`, 3 threads (one per partition) | Spark `readStream.format("kafka")`, offsets in its own checkpoint |
| Processing | Store the message unchanged (`tijdstip` → `@timestamp`) | Parse, zone (4 decimals), 5-minute tumbling window, 3-minute watermark, average |
| Storage | Data stream `metrics-movingsense-default`, one document per measurement | Delta table `movingsense_zone_avg`, one row per window, quantity and zone |
| Schema | Index template with fixed mappings (`geo_point`, `keyword`, `scaled_float`, `date`) | Fixed `StructType` when parsing, columns of the Delta table |
| Analysis | Elasticsearch aggregations at query time (`geo_distance` + `date_histogram`, `geotile_grid`) | Aggregation while streaming in; `S2_02` reads the final results |
| Visualisation | Kibana: Lens (question 1) and Maps (question 2) | folium map per quantity in a notebook |
| Code | `ElasticSpark/ELK/` | `ElasticSpark/SparkStreaming/` |

## 2. Similarities

- **Same source.** The same generator, the same topic `movingsense` and the same message (`tijdstip`, `locatie`, `grootheid`, `meetwaarde`). Both read all messages, because each uses its own consumer group (Logstash) or its own offsets (Spark).
- **Event time.** Both place a measurement at the moment of measuring (`tijdstip`), not at the moment of arrival. A late LoRa message therefore ends up in the right period.
- **Fixed schema up front.** S1 defines the mappings in an index template before the first message; S2 parses with a fixed `StructType`. Neither lets the type be guessed.
- **Spatial cells within 10–100 m².** S1: `geotile_grid` precision 22 (≈ 6 m × 6 m ≈ 36 m²). S2: coordinates rounded to 4 decimals (≈ 11 m × 7 m ≈ 78 m²).
- **Same question.** Both show a heatmap of one quantity for a 5-minute period on a map of Antwerp.
- **Starting over.** Both have to be emptied when the generator sends history again (`reset.sh` for Kafka and Delta, deleting the data stream for Elasticsearch).

## 3. Differences per aspect

| Aspect | S1: ELK | S2: Spark |
|---|---|---|
| **When aggregation happens** | At query time: every query recalculates over the raw measurements | While streaming in: the average per zone and window is calculated once |
| **What is stored** | Every measurement separately | Only the result: one row per window, quantity and zone, with `n_readings` |
| **Resolution** | Free to choose per query (`precision` 21, 22, 23, ...). In Kibana Maps it follows the zoom level and the "Grid resolution" setting | Fixed during processing (4 decimals). Coarser is still possible later (combining zones with weights), finer is not |
| **Period** | Free: any time window, any perimeter, any interval | Fixed 5-minute windows. Longer periods are possible by combining windows with weights (`S2_02`), shorter ones are not |
| **Late messages** | Always stored, even 6 minutes late | Ignored as soon as their window has been closed by the watermark (3 minutes after the end of the window) |
| **Final or not** | A result over a recent period can still change if late messages arrive | Everything in Delta is final (append mode with watermark) and never changes again |
| **Delay until visible** | A few seconds after arrival | 4 to 5 minutes after the end of a window (watermark + generator that sends per minute + 30 s trigger) |
| **History (backfill)** | The data stream accepts old timestamps (which is why it is not a time series data stream) | Processed in batches of at most 3,000,000 messages, so that a normal backfill (7 days with 500 bikes ≈ 1.9 million messages) fits in one batch. Smaller batches would drop rows: Spark divides a batch by offsets, the partitions then run minutes apart in `tijdstip`, and the watermark follows the partition furthest ahead. Within one large batch, Spark still counts late messages, because the watermark only moves between batches |
| **Fault tolerance** | Logstash keeps its offsets in Kafka (consumer group). After a crash, messages can be read again and stored twice (at-least-once) | Checkpoint with offsets and state; Delta writes every batch exactly once (exactly-once) |
| **Memory and scale** | Elasticsearch on one node with a 512 MB heap, Logstash 256 MB. Scaling out: more nodes and shards | One local Spark driver with a 1 GB heap. The state of the open windows is in RocksDB (on disk), not on the heap. Scaling out: more executors |
| **Visualisation** | Kibana: no code, interactive, filters and time picker built in | Has to be built yourself (folium). More work, but full control (e.g. real zone size, weighted average over a period) |
| **Questions answered** | Question 1 (evolution around a coordinate, 100 m perimeter) and question 2 (5-minute heatmap) | 5-minute heatmap. Question 1 is only possible approximately: the perimeter becomes a set of 78 m² zones and time becomes 5-minute steps |
| **Configuration vs code** | Mostly configuration: pipeline, index template, Kibana objects (`.ndjson`), queries as JSON | Python code in notebooks: schema, zones, watermark, output mode, checkpoint, trigger |
| **Query complexity** | Every analysis question is one query of ≈ 25 lines of JSON: a `bool.filter` (quantity, period, `geo_distance`) and one aggregation (`date_histogram` or `geotile_grid`) with `avg`. No code around the query is needed | The "answer" is in the streaming job (≈ 95 lines of code, without debug cells) and the heatmap notebook (≈ 75 lines). After that, a question is a simple read and filter operation on the Delta table, but the computation (zone, window, watermark) is in code that has to be written up front |
| **Storage volume** | One document per measurement: measured ≈ 80 bytes per document (1.66 million documents = 132 MB, 1 primary shard, no replicas). Grows linearly with the number of messages | One row per window, quantity and zone: grows with the number of active zones, not with the number of messages. With 500 bikes, `n_readings` is almost always 1, so the difference is small; it grows as more measurements fall into the same zone |

## 4. Pros and cons

### S1: ELK

| Pros | Cons |
|---|---|
| Raw measurements are kept: resolution, perimeter and period are only chosen at query time | Every measurement is stored separately: the volume grows with every message |
| No data lost: late messages are stored too | Aggregations are recalculated on every query: more expensive with a lot of data and many users |
| Near real-time: a measurement is visible within a few seconds | No final results: a recent period can still change later because of late messages |
| Kibana: maps and charts without code, interactive zooming and filtering | The resolution in Kibana Maps depends on the zoom level: a fixed cell size needs extra attention |
| Geo functions built in (`geo_point`, `geo_distance`, `geotile_grid`) | Dropping late messages is only possible with custom logic on the clock (not on the data), which would also throw away the history |
| Mostly configuration, little code | At-least-once: duplicate documents are possible after a crash |
| Queries stay short: one filter and one aggregation (≈ 25 lines of JSON) per analysis question | Every stored measurement costs storage (≈ 80 bytes), even if only the average per zone is needed. By estimate (not measured), with 10,000 bikes and 3 measurements per minute that is ≈ 43 million documents ≈ 3.4 GB per day |

### S2: Spark Structured Streaming

| Pros | Cons |
|---|---|
| Results are calculated once and are ready in Delta | Zone and window are fixed up front: a different resolution or period requires reprocessing |
| Append mode with watermark: everything in Delta is final | Late messages are ignored: final, but not complete |
| Exactly-once to Delta via checkpoint and transaction log | Delay of 4 to 5 minutes after the end of a window |
| The Delta table is regular data for further processing (e.g. a data warehouse) | The state of the open windows has to be kept: with the default state store (on the heap) the job got stuck with a lot of data, which is why it is in RocksDB on disk (see [5](#5-what-we-saw-ourselves)) |
| Full control in code: watermark, weighted averages, own visualisation | More concepts to master (watermark, output modes, checkpoint, trigger) and more code |
| Watermarking is built in and works on event time | The visualisation has to be built yourself and becomes slow with many points |

## 5. What we saw ourselves

| Observation | S1 | S2 |
|---|---|---|
| Same data | For GELUID between 29/10 16:00 and 16:05 UTC: 668 measurements (demo run 28/10 16:00–16:05: 42,599) | Exactly the same counts in Delta: both process the same messages |
| Data density | With 500 bikes ≈ 300 measurements per minute | In 5 minutes ≈ 1,500 to 2,000 zones get a measurement; `n_readings` is almost always 1. A longer period or more bikes gives a fuller map |
| Resolution in practice | From precision 23 (≈ 9 m²) on, almost every cell contains one measurement: the map then shows individual measurements instead of averages | Same effect at 78 m²: with 500 bikes, the average per zone is usually one measurement |
| Late messages | All stored | Watermark test: a message 1 minute old was in Delta (window 11:35–11:40, 99.9), a message 15 minutes old was not |
| Large volume (≈ 310,000 messages/min, ≈ 500,000 bikes) | Not tested | `OutOfMemoryError` in the Spark driver (1 GB) with the default state store, which kept the state of ≈ 1 million zone groups per window on the heap. A batch of 2,000,000 messages also caused an `OutOfMemoryError` that way. That is why the state is now in RocksDB (on disk) |
| Starting over | Delete the data stream and reinstall the index template | `reset.sh`: topic, Delta table and checkpoint. A changed number of shuffle partitions only takes effect after a reset; it is fixed in the checkpoint |

### The same 5 minutes in S1 and S2

Question 2, FIJNSTOF, each time the same 5-minute window and the same messages. Left Kibana (S1), right the map code of `S2_02` (S2). The Kibana screenshots were taken before the Kibana objects were translated to English, so their labels are in Dutch.

**Assignment settings** (500 bikes, 1 measurement per minute), 29/10 16:00–16:05 UTC, the same map view (centred on Groenplaats, Kibana zoom 14 = Leaflet zoom 15: Kibana uses tiles of 512 pixels, Leaflet of 256):

| S1: Kibana | S2: Spark + folium |
|---|---|
| ![S1, FIJNSTOF, 5 minutes](ELK/img/q2_heatmap_pm_5min.png) | ![S2, FIJNSTOF, 5 minutes](SparkStreaming/img/08_5min_pm_kibana_view.png) |

**Demo run** (10,000 bikes, 3 measurements per minute), 28/10 16:00–16:05 UTC. The demo data is no longer available, so the S2 map is an existing image with a different map view (one zoom level closer, around Groenplaats):

| S1: Kibana | S2: Spark + folium |
|---|---|
| ![S1, FIJNSTOF, 5 minutes, demo run](ELK/img/demo/q2_heatmap_pm_5min.png) | ![S2, FIJNSTOF, 5 minutes, demo run](SparkStreaming/img/demo/01_5min_pm_zoom.png) |

What the pairs show:

- **Cell size.** S1 groups with `geotile_grid` precision 22 (≈ 6 m × 6 m ≈ 36 m²), S2 with 4 decimals (≈ 11 m × 7 m ≈ 78 m²). Both are within the assignment's 10–100 m², but they are different cells: an S1 cell and an S2 zone do not match one to one.
- **Drawing.** Kibana draws every cell as a dot of fixed size on the screen; S2 draws every zone at its real size. That makes the S1 map look much fuller, while the same number of measurements is behind it. With the assignment's settings, the S2 zones are only a few pixels in size at this zoom level.
- **Resolution when zooming.** In Kibana the precision depends on the zoom level: zooming in gives finer cells. The S2 zones are fixed in Delta: zooming in only makes them bigger.
- **Background.** Kibana uses its own base map, S2 uses `Esri.WorldGrayCanvas`. Both draw the banks of the Scheldt slightly differently from the generator's OpenStreetMap data.

**Coarser cells, 24 hours** (assignment settings, 28/10 20:05 → 29/10 20:05 UTC), the whole city (Kibana zoom 11 = Leaflet zoom 12):

| S1: Kibana, zoomed out | S2: zones at 3 decimals |
|---|---|
| ![S1, FIJNSTOF, 24 hours, whole city](ELK/img/q2_heatmap_pm_24h_city.png) | ![S2, FIJNSTOF, 24 hours, 3 decimals](SparkStreaming/img/07_24h_3dec_pm.png) |

- **S1** chooses the coarser cells itself: at zoom 11, Kibana requests `grid_precision` 8 per map tile, so geotile precision 11 + 8 = 19 (≈ 48 m × 48 m ≈ 2,300 m²). The same raw measurements; nothing is reprocessed. The layer label still says "geotile 22, ~36 m²", but that is only correct at zoom 14.
- **S2** has the 4-decimal zones in Delta. `S2_02` makes coarser zones (3 decimals, ≈ 111 m × 70 m ≈ 7,800 m²) by rounding them and combining them with weights. Finer than 4 decimals is no longer possible.
- At this zoom level the Kibana dots overlap, which makes the whole city look filled. In S2 every zone has its real size and the gaps where nobody rode stay visible. The pattern is the same in both: high along the major roads and in the port.

All images per approach: `SparkStreaming/README.md` (Results) and `ELK/img/README.md`.

## 6. When to use which approach

| Situation | Best choice | Why |
|---|---|---|
| Exploratory analyses, questions that still change | S1 | Raw data kept, everything chosen at query time |
| Every measurement must be kept, including late ones | S1 | No watermark, nothing thrown away |
| Seeing right away what is happening now | S1 | Seconds instead of minutes |
| Fixed, recurring aggregations on large volumes | S2 | Calculate once, compact results |
| Results must be final and stored exactly once | S2 | Append mode with watermark, exactly-once to Delta |
| The results feed further processing (e.g. a data warehouse) | S2 | Delta is a regular table for Spark |

The two do not exclude each other. Because Kafka gives every consumer group all messages, S1 and S2 can run side by side on the same topic: ELK for exploration and the last few minutes, Spark for the final aggregates.

## 7. Conclusion

The biggest difference is **when** the computation happens. S1 keeps everything and calculates on every question: flexible, complete and quickly visible, but without final results and with a growing volume. S2 calculates while streaming in: compact, final results that are written exactly once, but with fixed zones and windows, a few minutes of delay and without the messages that arrive after the watermark.

For the MovingSense question (a heatmap per quantity and per 5 minutes), both give a correct answer. For exploration and changing questions S1 is more convenient; for a fixed, scalable processing whose results are used further, S2 is the better foundation.
