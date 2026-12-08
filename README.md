# Smart Home Data Platform

> An end-to-end data engineering platform for smart home IoT data: streaming ingestion, lakehouse storage, Spark processing, an OLAP serving layer and data quality monitoring. Everything runs locally with Docker Compose.

![Status](https://img.shields.io/badge/status-work%20in%20progress-orange)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Docker](https://img.shields.io/badge/docker-compose-2496ED)

---

## Overview

Smart home sensors (temperature, humidity, power consumption, motion, door state) produce a continuous stream of time-series events. This project builds the data platform behind them:

- **Ingest** sensor events over MQTT and buffer them durably in Kafka
- **Store** raw and processed data in a lakehouse (SeaweedFS + Parquet) following the medallion architecture
- **Process** data with Spark, in both streaming and batch mode
- **Serve** aggregated data from ClickHouse to Grafana dashboards
- **Orchestrate** batch jobs, data quality checks and reconciliation with Airflow

The project starts with a sensor simulator, so it can be run on any laptop. Real devices can replace the simulator later without pipeline changes, because every producer follows the same [data contract](#data-contract).

### Why this project

- Practice the modern data stack (Kafka, Spark, Airflow, ClickHouse) on a realistic IoT use case
- Handle real streaming problems: late-arriving events, duplicates, out-of-order data, device dropouts
- Design an analytics (OLAP) serving layer separately from the operational (OLTP) side of a smart home

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        SIM[Sensor simulator]
        DEV[Real devices<br/>planned]
    end

    SIM -->|MQTT| MQ[Mosquitto]
    DEV -.->|MQTT| MQ
    MQ --> BR[MQTT-Kafka bridge]
    BR --> K[(Kafka)]

    K --> SS[Spark Structured Streaming]
    SS --> B[(Bronze<br/>raw Parquet)]
    SS --> S[(Silver<br/>cleaned Parquet)]

    subgraph Lakehouse [SeaweedFS S3]
        B
        S
        G[(Gold<br/>aggregates)]
    end

    S --> SB[Spark batch jobs]
    SB --> G
    G --> CH[(ClickHouse<br/>OLAP serving)]
    CH --> GF[Grafana]

    AF[Airflow] -. orchestrates .-> SB
    AF -. data quality and reconciliation .-> CH
    PG[(Postgres<br/>device registry,<br/>Airflow metadata)] --- AF
```

### Data flow

| Layer | Storage | Content |
|---|---|---|
| **Bronze** | SeaweedFS, Parquet | Raw events as received from Kafka, partitioned by date. Nothing is dropped. |
| **Silver** | SeaweedFS, Parquet | Validated, deduplicated, typed events. Late events handled with watermarks. |
| **Gold** | SeaweedFS + ClickHouse | Hourly and daily aggregates, energy usage per room and device, anomaly flags. |

---

## Tech stack

| Component | Tool | Why |
|---|---|---|
| Device messaging | Mosquitto (MQTT) | Lightweight publish/subscribe protocol, the standard for IoT devices |
| Event streaming | Apache Kafka (KRaft mode) | Durable, replayable event log that decouples devices from processing |
| Processing | Apache Spark (PySpark) | One engine for both streaming and batch workloads |
| Data lake | SeaweedFS (S3 API) + Parquet | Actively maintained, Apache 2.0, S3-compatible object storage. Replaced MinIO, whose community edition is no longer maintained |
| Serving (OLAP) | ClickHouse | Columnar database optimized for time-based analytical queries |
| Metadata (OLTP) | PostgreSQL | Device and room registry, Airflow metadata |
| Orchestration | Apache Airflow | Scheduling, retries, backfills and data quality checks |
| Visualization | Grafana | Time-series dashboards on top of ClickHouse |
| Infrastructure | Docker Compose | The whole stack starts with one command |

The reasoning behind each choice, including trade-offs and alternatives considered, is documented in [`docs/decisions/`](docs/decisions/).

---

## Data contract

All producers, simulated or real, publish to the same topic pattern and message schema.

**MQTT topic**

```
home/{room}/{device_id}/{metric}
```

Example: `home/living_room/temp_01/temperature`

**Message payload**

```json
{
  "device_id": "temp_01",
  "room": "living_room",
  "metric": "temperature",
  "value": 26.4,
  "unit": "celsius",
  "event_time": "2026-12-08T14:30:00Z",
  "message_id": "6f1c2a4e-..."
}
```

- `event_time` is set by the device and is used for windowing, not the arrival time
- `message_id` is used for deduplication

Full JSON schemas are in [`contracts/`](contracts/).

---

## Data model

The gold layer follows a star schema:

- **Fact:** `fact_sensor_reading` (one row per reading) and `fact_energy_hourly` (hourly aggregate)
- **Dimensions:** `dim_device`, `dim_room`, `dim_time`

In ClickHouse, dimension attributes are partly denormalized into fact tables to avoid expensive joins at query time.

---

## Repository structure

```
smart-home-data-platform/
├── docs/
│   ├── architecture/      # Architecture diagrams
│   └── decisions/         # Architecture decision records
├── contracts/             # MQTT topic conventions and JSON schemas
├── infra/                 # Service configs (Mosquitto, Kafka, Postgres, ClickHouse, SeaweedFS, Grafana)
├── simulator/             # Sensor data generator
├── ingestion/             # MQTT to Kafka bridge
├── processing/
│   ├── streaming/         # Spark Structured Streaming jobs
│   └── batch/             # Spark batch jobs (silver to gold)
├── scripts/               # Utility scripts
└── docker-compose.yml
```

---

## Getting started

> The stack is being built phase by phase. Commands below describe the target setup.

**Requirements:** Docker and Docker Compose, about 8 GB of free RAM for the full stack.

```bash
git clone https://github.com/ngochai711/smart-home-data-platform.git
cd smart-home-data-platform
cp .env.example .env

# Phase 1: ingestion only (MQTT, Kafka, simulator)
docker compose --profile ingestion up -d

# Full stack
docker compose --profile full up -d
```

---

## Roadmap

- [ ] **Phase 1: Ingestion.** Sensor simulator, MQTT broker, MQTT-to-Kafka bridge, raw storage
- [ ] **Phase 2: Processing and serving.** Spark streaming and batch, medallion layers, ClickHouse, Grafana dashboards
- [ ] **Phase 3: Orchestration and quality.** Airflow DAGs, data quality checks, reconciliation between layers, alerting, tests and CI
- [ ] **Phase 4: Real devices.** Zigbee sensors through Zigbee2MQTT and Home Assistant on a Raspberry Pi edge node
- [ ] **Phase 5: Intelligence.** Anomaly detection, energy forecasting, a self-hosted AI assistant using both operational and analytical data
- [ ] **Phase 6: Cloud.** Process on Databricks and load the gold layer into BigQuery for comparison with the local stack

---

## Author

**Ngoc Hai**, Data Engineer
GitHub: [@ngochai711](https://github.com/ngochai711)