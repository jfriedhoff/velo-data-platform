# Generator – MovingSense event generator (S1 and S2)

Python application (no Spark) that simulates Velo bikes with sensors. Every bike in use sends one measurement per minute to Kafka (topic `movingsense`). Logstash (S1) and Spark Structured Streaming (S2) both read from that topic.

## Table of contents

- [Getting started](#getting-started)
- [Message](#message)
- [Kafka: key and partitioning](#kafka-key-and-partitioning)
- [Spatial and temporal pattern](#spatial-and-temporal-pattern)
  - [Grid (`precompute.py`)](#grid-precomputepy)
  - [Bikes riding around](#bikes-riding-around)
  - [Measured value per quantity](#measured-value-per-quantity)
  - [Events: temporary hotspots](#events-temporary-hotspots)
- [LoRa: late and lost messages](#lora-late-and-lost-messages)
- [History (backfill)](#history-backfill)
- [Starting over](#starting-over)

| File | Contents |
|---|---|
| `generator.py` | The generator: bikes, measured values, events, LoRa delay, sending live to Kafka |
| `backfill.py` | Fast history: the same simulation in parallel processes, sent with `confluent-kafka` |
| `precompute.py` | One-time: builds the grid of Antwerp from OpenStreetMap |
| `antwerp_cells.npz` | Output of `precompute.py` (in Git, so that precompute does not need to run again) |
| `cache/` | Cache of the OpenStreetMap responses of `precompute.py` (not in Git, listed in `.gitignore`) |
| `../reset.sh` | Empties the Kafka topic and the Spark table (see [Starting over](#starting-over)) |

## Getting started

One-time:

- Add `127.0.0.1 kafka` to the hosts file: `C:\Windows\System32\drivers\etc\hosts` on Windows, `/etc/hosts` on Linux/macOS. The generator connects to `127.0.0.1:9092`, but Kafka advertises itself as `kafka:9092`.
- `pip install numpy kafka-python tzdata` (and `confluent-kafka` for `--fast-backfill`).
- `precompute.py` is not needed: `antwerp_cells.npz` is in Git. To rebuild it, run `pip install osmnx shapely pyproj` and `python precompute.py`.

Kafka must be running (see `ElasticSpark/ELK/README.md`, step 1). Then, from the repo root:

```bash
python ElasticSpark/generator/generator.py                                    # live only
python ElasticSpark/generator/generator.py --backfill-days 1                  # 1 day of history in this process, then live
python ElasticSpark/generator/generator.py --fast-backfill                    # 7 days of history in parallel, then live
python ElasticSpark/generator/generator.py --fast-backfill --backfill-days 20 --workers 4
python ElasticSpark/generator/backfill.py                                     # only 7 days of history, not live
```

| Start | Default history | Setting at the top of `generator.py` |
|---|---|---|
| `generator.py` | 0 days (live only) | `BACKFILL_DAYS` |
| `generator.py --fast-backfill` | 7 days | `FAST_BACKFILL_DAYS` |
| `backfill.py` | 7 days | `FAST_BACKFILL_DAYS` |

`--backfill-days N` (or `--days N` for `backfill.py`) always overrides the default, also together with `--fast-backfill`. `--workers` defaults to the number of cores − 1.

Every live minute, the generator prints the number of sent, late and lost messages, and every event that starts (`[event] concert @ Sportpaleis at lat ..., lon ..., Tue 27/10 19:12 - 23:05`).

All settings are at the top of `generator.py` in the `CONFIG` block, e.g. `N_VEHICLES` (number of bikes, currently 500), `SENSOR_CHANCE` and `SEED` (a fixed number = a reproducible run).

## Message

One message = one measurement of one quantity:

```json
{"tijdstip": "2026-10-23T12:02:03+00:00",
 "locatie": {"lat": 51.219756, "lon": 4.384212},
 "grootheid": "GELUID",
 "meetwaarde": 63.2}
```

The field names and quantity values are Dutch, as specified by the assignment: `tijdstip` = timestamp, `locatie` = location, `grootheid` = quantity, `meetwaarde` = measured value.

| Field | Why like this |
|---|---|
| `tijdstip` | ISO 8601 in UTC, the moment of measuring (not of sending). A late message keeps its original timestamp, so that Elasticsearch and Spark put it in the right period |
| `locatie` | Object `{lat, lon}`: Elasticsearch recognises this directly as a `geo_point`. 6 decimals ≈ 0.1 m |
| `grootheid` | `GELUID` (noise, dB), `FIJNSTOF` (particulate matter, µg/m³) or `TEMPERATUUR` (temperature, °C) |
| `meetwaarde` | 2 decimals |

The vehicle is not in the message: according to the assignment, it does not matter which vehicle took a measurement.

## Kafka: key and partitioning

**Key = the zone**: lat and lon rounded to 4 decimals, e.g. `"51.2198_4.3842"` (≈ 11 m × 7 m ≈ 78 m²). This is the same zone Spark groups by (`ZONE_DECIMALS = 4`). The assignment asked for zones of "about a hundred metres" by rounding to 3 decimals, but also for a heatmap resolution between 10 and 100 m²; 3 decimals give ≈ 7,800 m² in Antwerp, so the coach confirmed 4 decimals.

- Kafka chooses the partition with a hash (murmur2) of the key. All measurements of one zone therefore always end up in the same partition, and within a partition the order is preserved.
- Antwerp has ≈ 2.6 million possible zones (≈ 204 km² / 78 m²). In 5 minutes during the day, only ≈ 1,500 of them get a measurement. The hash spreads them evenly over the partitions; there is no "hot" partition.
- Alternatives we did not choose:
  - **Quantity as key**: only 3 keys for 3 partitions. Two quantities can fall into the same partition and the volumes differ (the chance of having a sensor differs per quantity), so the partitions get an uneven load. `ElasticSpark/DEMOS.ipynb` (section 1) shows this with our data: with the quantity as key, GELUID and FIJNSTOF end up together in partition 1 and partition 0 stays empty (0% / 58% / 42%). With the zone as key it is 33% / 33% / 34%.
  - **Vehicle as key**: not in the message and, according to the assignment, not relevant.
  - **No key**: a distribution without any relation between the messages in a partition.
- The generator rounds the zone half-up, like Spark's `round()`, and calculates on whole micro-degrees for that. `np.round` rounds half-to-even and would give a different zone than Spark for a value like 51.21975.
- `backfill.py` uses `confluent-kafka` with `partitioner = murmur2_random`. That way the same key gets the same partition as with `kafka-python` in `generator.py` (both murmur2 like Java). The default partitioner of `confluent-kafka` would choose different partitions.
- **3 partitions** (`KAFKA_NUM_PARTITIONS` in `DockerSetup/elk_kafka/docker-compose.yml`, and `PARTITIONS` in `reset.sh`). Logstash reads with 3 consumer threads, one per partition. Spark reads every batch with one task per Kafka partition, so 3 read tasks (`minPartitions` = 3 does not change that, see `SparkStreaming/README.md`).
- **Why 3.** Within a consumer group, each partition is read by at most one consumer. 3 partitions = 3 Logstash consumer threads, which therefore all have work. More partitions only help if there are also more consumers, and for our volume (≈ 300 messages per minute with 500 bikes) 3 is plenty. Partitions can be added later, not removed. Adding them does change which partition a key gets (hash modulo the number of partitions), so the old and new messages of a zone would then be in different partitions.
- **One broker, replication factor 1.** A broker is one Kafka server that stores partitions and serves producers and consumers. The course's `docker-compose.yml` starts one, so every partition exists only once. In production you run several brokers: the partitions are then spread over the brokers (storage and work distributed), and with a replication factor of e.g. 3, every partition has copies on other brokers, so that it survives if a broker fails.
- **Spark and the key.** Spark does not know how Kafka is partitioned and therefore cannot skip the shuffle for the `groupBy`. For a stateful aggregation, Spark also requires its own hash partitioning, so that the state of a group is in the same partition in every batch. Flink can do this (`reinterpretAsKeyedStream`, experimental). The key does make the shuffle smaller: before the shuffle, Spark aggregates per task (`partial_avg`: sum and count per group). Because all measurements of a zone are in the same Kafka partition and therefore in the same read task, only one row per group goes through the shuffle. With a random distribution, the same group can occur in every task and thus produce up to (number of tasks) rows.
- **How much that gains** depends on the number of rows per group per micro-batch: the gain is largest with many rows per group and many different groups, and is at most a factor equal to the number of read tasks (3 in our case). With few different groups, the shuffle is small anyway, however the data is distributed. With 500 bikes, a group (window × quantity × zone) almost always has only one measurement, so the gain is small for us. With many more bikes or coarser zones it grows.
- **Where the key gains more.** With a consumer that works per partition and keeps its own state per zone, without a shuffle. For example, several instances of a Python consumer in one consumer group that raise an alarm when a zone has 5 measurements in a row above a threshold: every instance gets its own partitions and therefore sees all measurements of its zones, in order. With a random key, the measurements of one zone would be spread over several instances.

**Check on the real topic**: `ElasticSpark/DEMOS.ipynb`, section 1.6, shows the number of messages per partition since the topic was created (Kafka must be running). With an even distribution, the three counts are close to each other.

## Spatial and temporal pattern

The assignment asks for a heatmap that shows clear variation across the city and over time. To achieve this, the generator works with the real map of Antwerp and with time patterns.

### Grid (`precompute.py`)

- The boundary of the municipality of Antwerp (≈ 204 km²) from OpenStreetMap, divided into cells of 10 m × 10 m in Belgian Lambert 72 (unit: metre).
- Per cell, the distance to major roads (motorway, trunk, primary), parks, water, industry/port and the centre (Groenplaats).
- Locations for concerts: Sportpaleis, Groenplaats, Park Spoor Noord, Antwerpen-Centraal, Stadspark, Het Steen. They are looked up (geocoded), not hard-coded.
- A weight per cell: the closer to the centre or a major road, the more bikes. There are never measurements on water.

### Bikes riding around

- Every bike has a fixed set of sensors (`SENSOR_CHANCE`: noise 60%, particulate matter 50%, temperature 70%, at least one). Each measurement is for one of that bike's sensors.
- Bikes do not jump: they make rides of 5 to 25 minutes at 7 to 25 km/h, with short stops (traffic light, shop). After a ride they stay where the ride ended. Parked bikes do not measure (confirmed by the coach); a short stop during a ride counts as in use.
- Every minute they try 5 directions around their current direction and pick one, with a higher chance towards busy places. Water and the city boundary are off-limits; at a dead end they turn around.
- Crossing the Scheldt goes via the Sint-Anna tunnel or the Kennedy tunnel. In a tunnel they send nothing (LoRa does not reach underground).
- The share of bikes in use follows an hourly table (`ACTIVITY_WEEKDAY` / `ACTIVITY_WEEKEND`): 5% at night, peaks in the morning and evening rush hours on weekdays. So there are few measurements at night.
- The number of bikes with a sensor module (`N_VEHICLES = 500`) was given by the coach; the assignment itself did not specify it.

### Measured value per quantity

| Quantity | Formula (simplified) | Pattern on the map |
|---|---|---|
| GELUID (noise, dB) | 42 + 28 · road proximity · traffic + 5 · traffic − 6 in a park + noise, capped to 30–115 | Loud along major roads, especially during rush hour, quiet in parks |
| FIJNSTOF (particulate matter, µg/m³) | 6 + 14 · road proximity · traffic + 12 · port proximity + weather + noise, at least 1 | High along roads and in the port, varies with the weather |
| TEMPERATUUR (temperature, °C) | season + daily cycle + weather + heat island · (1 + 2 · night) − 1.5 in a park − 1 near water + noise | Warmer in the centre (especially at night), cooler in parks and near water |

- **Traffic** follows an hourly table (`TRAFFIC_WEEKDAY` / `TRAFFIC_WEEKEND`): 0.15 at night to ≈ 1 in the evening rush hour. Values between two hours are interpolated per minute.
- **Proximity** decreases exponentially with distance: road over ≈ 80 m for noise and ≈ 150 m for particulate matter, port over ≈ 1.5 km, centre over ≈ 2.5 km.
- **Season**: ≈ 4 °C in mid-January to ≈ 18 °C in mid-July. **Daily cycle**: ± 4 °C, warmest around 15:00.
- **Weather**: one value for the whole city that slowly fluctuates around 0 (Ornstein-Uhlenbeck process). Warm/cold periods typically last 3 days (σ 3 °C), smog/clean air typically 1 day (σ 6 µg/m³).
- Time patterns work in Belgian time (`Europe/Brussels`). The simulation clock itself runs in UTC, so that the switch to summer or winter time does not cause duplicate or missing minutes.

### Events: temporary hotspots

On top of the fixed pattern, events start at random (`EVENT_TYPES`). Their effect decreases with the distance to the centre (Gaussian shape) and builds up and fades out at the start and end.

| Event | When | Where | Duration, radius | Extra at the centre |
|---|---|---|---|---|
| Concert | ≈ 1.8 per day, starts 18:00–21:00 | One of the concert locations | 3–5 h, 200–350 m | +25 dB, +4 µg/m³, +0.8 °C |
| Construction site | ≈ 2.4 per weekday, starts 7:00–9:00 | Anywhere, half of them next to a major road (roadworks) | 6–9 h, 80–150 m | +18 dB, +25 µg/m³ |
| Traffic jam | ≈ 2.5 per weekday during rush hour, + 2 per day per roadworks site | On a major road, within 300 m for roadworks | 1–3 h, 300–500 m | +8 dB, +15 µg/m³, +0.3 °C |

This way the heatmap also changes from hour to hour and from day to day, not just according to a fixed schedule.

## LoRa: late and lost messages

| Setting | Value | Effect |
|---|---|---|
| `LATE_FRACTION` | 3% | Arrives 1 to 6 minutes late (`LATE_DELAY_MIN`), with the original `tijdstip` |
| `DROP_FRACTION` | 1% | Never arrives |
| In a tunnel | – | No measurement |

The delay deliberately goes beyond Spark's watermark of 3 minutes. Some of the late messages therefore fall within the watermark and still count, others arrive too late and are ignored by Spark (see `ElasticSpark/SparkStreaming/README.md`). Elasticsearch stores all of them.

When live, the generator only sends a minute once that minute is over. Late messages wait in a queue (a heap on arrival time) and are sent in the minute in which they "arrive".

## History (backfill)

With `--backfill-days N`, the simulation starts N days in the past. Those minutes are sent as fast as possible, after which the generator continues live. That way there is enough data for the analyses over time (S1 question 1) right from the start.

- `generator.py` alone: one process with `kafka-python`. No history by default (`BACKFILL_DAYS = 0`). Slow for several days with many bikes.
- `--fast-backfill`: the history goes through `backfill.py`, 7 days by default (`FAST_BACKFILL_DAYS`).
  - Bikes do not affect each other, so the fleet is split over several **processes** (not threads: Python only runs one thread at a time for this kind of computation). Sent with `confluent-kafka` (a C library, much faster).
  - Weather and events belong to the whole city. Every process draws them from the same random generator with the same seed, so all processes see exactly the same weather and the same events.
  - The processes stay in step: after every simulated minute, each process first sends all its buffered messages to Kafka (`flush`) and then waits for the others (barrier). Otherwise one process could get hours of simulation time ahead, and Spark's watermark would then discard the messages of the slower processes as too late.
  - Staying in step costs time: every minute waits for the slowest process. 7 days with 20,000 bikes took ≈ 10 minutes this way instead of ≈ 2 minutes without a barrier, but the messages are in time order in Kafka.
  - The backfill itself takes a while. That is why the generator repeats it until it has (almost) caught up, and then continues live with the bikes, the weather and the events where the backfill stopped.
  - The simulation code is that of `generator.py`, so history and live data look the same.

## Starting over

Every generator run with history sends new random values for a period that may already be in Kafka, Delta or Elasticsearch. First stop the generator and the Spark streaming query, then run from the repo root:

```bash
ElasticSpark/reset.sh        # asks for confirmation, -y = without
```

- `reset.sh` is a bash script: on Windows, run it in WSL or Git Bash, not in PowerShell.
- It deletes the topic `movingsense` and recreates it with 3 partitions.
- It deletes the Delta table `spark-warehouse/movingsense_zone_avg` and the checkpoint of the streaming job.
- Elasticsearch is not emptied; see `ElasticSpark/ELK/README.md` → Starting over.
- If the generator is still running while the topic is gone, Kafka recreates it automatically with the default number of partitions. That is why you stop the generator first.
