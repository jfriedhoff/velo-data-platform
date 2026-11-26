# Velo Data Platform

A data engineering project on Velo, the bike-sharing system of Antwerp: a **data warehouse** with Spark and Delta Lake on top of the operational ride database, and an **IoT streaming pipeline** that processes simulated sensor data from the bikes in two ways: with the ELK stack and with Spark Structured Streaming.

Team project for the Data Engineering course at Karel de Grote University of Applied Sciences (KdG), autumn 2026, by **[Jonas Friedhoff](https://github.com/jfriedhoff)** and **[Romeo Weyns](https://github.com/4chlys)**.

## Table of contents

1. [Part 1: Data warehouse](#part-1-data-warehouse)
2. [Part 2: MovingSense IoT streaming](#part-2-movingsense-iot-streaming)
3. [Tech stack](#tech-stack)
4. [Who did what](#who-did-what)
5. [Repository structure](#repository-structure)
6. [Running it](#running-it)
7. [Glossary of Dutch terms](#glossary-of-dutch-terms)

## Part 1: Data warehouse

Management wants to know which factors influence riding behaviour. The data warehouse is a star schema around the subject area *Ride*, built from an extract of the Velo operational database (PostgreSQL, ≈ 3.7 million customer rides) and a folder of OpenWeather API responses.

![Star schema](star_schema_ride.jpg)

```
PostgreSQL (velo) ──┐
                    ├─> Spark SQL ETL (one notebook per table) ─> Delta Lake star schema ─> analysis queries
weather/*.json ─────┘
```

- **Analysis and design:** [`analysis.md`](analysis.md) holds the analysis questions, definitions, the ERD, the source-to-target mapping per column, the joins, open issues in the source data and the design decisions.
- **ETL:** [`DWH/`](DWH/) has one notebook per table, numbered in execution order: `dim_date`, `dim_weather`, `dim_lock`, `dim_vehicle_type`, `dim_customer` and `fact_ride`. Every notebook separates `#EXTRACT`, `#TRANSFORM` and `#LOAD` cells and has debug cells that prove the logic.
- **Analysis queries:** `DWH/S1_05_ANALYSIS_QUERIES.ipynb` and `DWH/S2_05_ANALYSIS_QUERIES.ipynb` answer the ten analysis questions using only the data warehouse.

Highlights:

- **SCD type 2** on the customer's address and on whether they live in the Velo area, with change detection via an MD5 hash over the SCD2 columns and half-open validity intervals, so every ride links to exactly one customer version.
- **Incremental loading** of the fact table: only rides with a higher `rideid` are extracted, and a `MERGE` on `ride_id` makes reruns idempotent.
- **Weather dimension** from raw OpenWeather JSON: every response is classified as pleasant, neutral or unpleasant and joined to the ride on start hour and zip code.
- **Identity surrogate keys** on all tables, with fixed `-1` rows for "no lock" (e-steps and scooters) and "unknown weather".
- **Parallel JDBC reads** and distance calculation in the source database (haversine), so Spark only reads the columns and rows it needs.
- Validation queries against the source in [`test_queries.sql`](test_queries.sql).

## Part 2: MovingSense IoT streaming

The city wants detailed measurements of noise, particulate matter and temperature. Instead of a fixed sensor network, the Velo bikes carry sensors that send a measurement every minute over LoRa. A Python generator simulates those bikes riding around Antwerp; two approaches then process the same Kafka stream into a heatmap per quantity.

```
                                  ┌─> Logstash ─> Elasticsearch (data stream) ─> Kibana        (S1)
Generator ─> Kafka (movingsense) ─┤
                                  └─> Spark Structured Streaming ─> Delta ─> folium heatmap    (S2)
```

- **Generator** ([`ElasticSpark/generator/`](ElasticSpark/generator/README.md)): bikes ride around a 10 m grid of Antwerp built from OpenStreetMap (major roads, parks, water, the port), never on water and through the real Scheldt tunnels. The measurements follow a spatial and temporal pattern: traffic, rush hours, the port, parks, the urban heat island, weather and random events such as concerts and roadworks. 3% of the messages arrive late and 1% get lost, like real LoRa traffic. The Kafka key is the zone, so all measurements of a zone go to the same partition.
- **S1: ELK** ([`ElasticSpark/ELK/`](ElasticSpark/ELK/README.md)): a Logstash pipeline writes to an Elasticsearch data stream with a predefined index template. The analysis questions are answered with aggregations (`geo_distance` + `date_histogram`, `geotile_grid`) and visualised in Kibana Lens and Maps.
- **S2: Spark Structured Streaming** ([`ElasticSpark/SparkStreaming/`](ElasticSpark/SparkStreaming/README.md)): 5-minute tumbling windows on event time with a 3-minute watermark. Only final results go to Delta (append mode), exactly once via checkpointing, with the state in RocksDB. A second notebook draws the heatmap with folium.
- **Comparison** ([`ElasticSpark/COMPARISON.md`](ElasticSpark/COMPARISON.md)): similarities, differences, pros and cons of both approaches, backed by measurements on the same data.

| S1: Kibana, 5-minute heatmap | S2: Spark + folium, 24 hours, coarser zones |
|---|---|
| ![Kibana heatmap](ElasticSpark/ELK/img/q2_heatmap_pm_5min.png) | ![Spark heatmap](ElasticSpark/SparkStreaming/img/07_24h_3dec_pm.png) |

## Tech stack

| Area | Technology |
|---|---|
| Processing | Apache Spark 4.2 (Spark SQL, Structured Streaming), PySpark, Jupyter |
| Storage | Delta Lake 4.4, PostgreSQL 18, Elasticsearch (data stream) |
| Streaming | Apache Kafka, Logstash, Python (`kafka-python`, `confluent-kafka`) |
| Visualisation | Kibana (Lens, Maps), folium (Leaflet) |
| Data generation | Python, NumPy, OpenStreetMap (`osmnx`, `shapely`, `pyproj`) |
| Infrastructure | Docker, Docker Compose |

## Who did what

The assignments split the work into two roles, S1 and S2. You will see this split in file names and documents throughout the repository.

| | S1: Romeo Weyns | S2: Jonas Friedhoff |
|---|---|---|
| **Data warehouse** | `dim_date`, `dim_weather` (including the generated weather responses), `dim_lock`; duration and the date, weather and lock keys in `fact_ride`; S1 analysis questions | `dim_vehicle_type`, `dim_customer` (SCD2); distance and the customer and vehicle type keys in `fact_ride`; S2 analysis questions |
| **IoT streaming** | Logstash, Elasticsearch and Kibana | Spark Structured Streaming, Delta and the heatmap |
| **Together** | Analysis and ERD, merging `fact_ride` into one notebook, the generator, the comparison of S1 and S2 | |

The tags `v1a`, `v1b`, `v2`, `v3` and `examen` mark the submissions of the individual assignments.

## Repository structure

```
├── analysis.md                  DWH analysis: questions, definitions, ERD, source mapping, design decisions
├── star_schema_ride.drawio/.jpg ERD of the star schema
├── test_queries.sql             Validation queries on the source database
├── DWH/                         ETL notebooks (one per table) and analysis queries
│   └── helper_functions/        haversine_km.sql (installed in the source), SCD2 test script
├── weather/                     OpenWeather responses (weather source of the DWH)
├── FileStore/tables/            weather_types.csv (rows of dim_weather)
├── ElasticSpark/                MovingSense IoT streaming
│   ├── generator/               Python event generator
│   ├── ELK/                     S1: Logstash pipeline, index template, queries, Kibana export
│   ├── SparkStreaming/          S2: streaming job, heatmap, VACUUM
│   └── COMPARISON.md            S1 vs S2
├── DockerSetup/                 Docker setup for Spark/Jupyter, PostgreSQL and the ELK stack + Kafka
├── ConnectionConfig.py          Spark session and connection helpers used by all notebooks
├── config.ini                   Connection profiles (local Docker defaults)
└── requirements.txt             Python packages for the IDE
```

## Running it

Requirements: Docker and Python 3.13.

### Data warehouse

1. Start PostgreSQL and the Spark/Jupyter container: `DockerSetup/deployDataArchitecture.sh` (or `.ps1` on Windows). Jupyter runs on http://localhost:8889 (password `data`) with the repository mounted as its working directory.
2. Load the Velo database into PostgreSQL as `velo`. **The database dump was provided by the course and is not part of this repository**, so the DWH notebooks cannot be run without it. Their saved outputs show the results of the final run.
3. Install the distance function in the source database: `docker exec -i postgres psql -U postgres -d velo < DWH/helper_functions/haversine_km.sql`.
4. Run the notebooks in `DWH/` in the order of their numbers: `S1_01` → `S1_02` → `S1_03` → `S2_01` → `S2_02` → `S1_S2_04` → `S1_05` / `S2_05`. `S1_00` only regenerates the files in `weather/`.

### IoT streaming

This part runs entirely on generated data. [`ElasticSpark/README.md`](ElasticSpark/README.md) has the step-by-step instructions: start Elasticsearch, Kibana and Kafka, install the index template, start Logstash, the Spark container and the generator, and import the Kibana objects.

## Glossary of Dutch terms

The assignments were in Dutch and prescribed some names and values, so a few Dutch terms remain in the data and the code:

| Term | English | Where |
|---|---|---|
| `tijdstip` | timestamp | MovingSense message field |
| `locatie` | location | MovingSense message field |
| `grootheid` | quantity | MovingSense message field |
| `meetwaarde` | measured value | MovingSense message field |
| `GELUID` | noise (dB) | value of `grootheid` |
| `FIJNSTOF` | particulate matter (µg/m³) | value of `grootheid` |
| `TEMPERATUUR` | temperature (°C) | value of `grootheid` |
| `Aangenaam` | pleasant | `dim_weather.weather_type` |
| `Neutraal` | neutral | `dim_weather.weather_type` |
| `Onaangenaam` | unpleasant | `dim_weather.weather_type` |
| `Onbekend` | unknown | `dim_weather.weather_type` (fixed row `-1`) |
| `Geen slot` | no lock | `dim_lock` (fixed row `-1`, rides with an e-step or scooter) |
| `ONTBREKEND` | missing | street name of one station in the source data |
| `Velo-gebied` | Velo area | the zip codes that have a Velo station |
