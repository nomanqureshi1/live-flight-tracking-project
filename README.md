# SkyPipe — Flight Data Engineering Pipeline

Live aircraft tracking data → Medallion architecture → Analytics-ready tables. All on Docker.

## Architecture

```
OpenSky API → Ingestion (Python) → MinIO Bronze (Parquet) → PySpark → MinIO Silver (Delta) → PySpark → MinIO Gold (Delta)
```

## Tech Stack

| Tool | Role |
|------|------|
| Docker Compose | Runs MinIO locally |
| PySpark (local) | Compute engine via VS Code |
| Delta Lake | ACID storage format on Silver & Gold |
| MinIO | S3-compatible data lake |
| YAML | Pipeline config (paths, credentials, thresholds) |
| OpenSky API | Live aircraft positions (~10,000+ per call) |

## Data Flow

- **Bronze** — Raw API data as Parquet (all strings, no transformation) → `s3a://bronze/flights/`
- **Silver** — Cleaned, type-cast, deduped Delta table (merge = idempotent) → `s3a://silver/flights/`
- **Gold Dimensions** (merge — new records only):
  - `dim_country` — origin_country, continent, region
  - `dim_time` — date, hour, day_name, month, year, quarter, is_weekend
  - `dim_altitude_band` — Ground / Low / Medium / High / Cruise / Upper Cruise
  - `dim_velocity_band` — Stationary / Taxi / Slow / Medium / Fast / Very Fast
- **Gold Fact** (overwrite — rebuilt from Silver each run):
  - `fact_flight_metrics` — measures joined to all 4 dimensions

## Quality Checks (run before Gold)

| Check | Rule |
|-------|------|
| Row count | Minimum 100 records |
| Null check | < 10% nulls on icao24, latitude, longitude, velocity |
| Freshness | Latest record within 24 hours |
| Uniqueness | Zero duplicates on icao24 + time_position |

Pipeline stops if any check fails.

## Project Structure

```
live-flight-tracking-project/
├── configs/
│   └── pipeline_flights.yaml       # All config: MinIO, paths, thresholds
├── src/
│   ├── ingestion/
│   │   ├── opensky_client.py       # API client with retry logic
│   │   └── writer.py               # Write raw data to Bronze
│   ├── transformations/
│   │   ├── cleaning.py             # Bronze → Silver (cast, clean, Delta merge)
│   │   └── gold/
│   │       ├── dim/
│   │       │   ├── dim_country.py
│   │       │   ├── dim_time.py
│   │       │   ├── dim_altitude_band.py
│   │       │   └── dim_velocity_band.py
│   │       └── fact/
│   │           └── fact_flight_metrics.py
│   ├── quality/
│   │   └── checks.py               # Row count, nulls, freshness, uniqueness
│   └── utils/
│       ├── config_loader.py         # Read YAML config
│       └── spark_session.py         # SparkSession with Delta + MinIO
├── tests/
├── runner.py                        # Runs full pipeline end-to-end
└── README.md
```

## Quick Start

### Prerequisites
- Docker running (MinIO container)
- Python with PySpark, delta-spark, requests, pyyaml
- MinIO buckets created: `bronze`, `silver`, `gold`

### Run
```bash
python runner.py
```

### Pipeline Output
```
=== BRONZE: Ingesting from OpenSky API ===
Written 10311 records to s3a://bronze/flights/ingestion_date=2026-03-15
=== SILVER: Cleaning and merging ===
Merged 48553 records into Silver
=== QUALITY: Running checks ===
[PASS] row_count
[PASS] null_check
[PASS] freshness
[PASS] uniqueness
All quality checks passed
=== GOLD: Building dimensions ===
Created dim_country with 116 countries
Created dim_time with 4 records
Created dim_altitude_band with 6 bands
Created dim_velocity_band with 6 bands
=== GOLD: Building fact table ===
Built fact_flight_metrics with 48553 records
=== Pipeline complete ===
```

## Config

Single YAML file controls everything — no hardcoded values in Python:

```yaml
spark:
  app_name: "skypipe"
  master: "local[*]"

minio:
  endpoint: "http://localhost:9002"
  access_key: "admin"
  secret_key: "password123"

storage:
  bronze: "s3a://bronze/flights"
  silver: "s3a://silver/flights"
  gold_dims: "s3a://gold/dimensions"
  gold_fact: "s3a://gold/facts"

source:
  api_url: "https://opensky-network.org/api/states/all"
  rate_limit_seconds: 10

transformations:
  dedup_keys: ["icao24", "time_position"]
  partition_by: "ingestion_date"

quality:
  checks: [row_count, null_check, freshness]
  min_rows: 100
```

## Design Principles

| Principle | How |
|-----------|-----|
| Config-driven | YAML defines what; Python defines how |
| Idempotent | Silver merge + Gold overwrite = safe to rerun |
| Modular | Each layer is an independent Python function |
| Quality-gated | Gold only builds if all checks pass |
