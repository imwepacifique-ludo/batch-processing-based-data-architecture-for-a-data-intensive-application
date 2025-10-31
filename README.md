# Batch Processing Repository — Full Locally Runnable Version

This repository serves as an implementation to a completely dockerized local batch-processing pipeline for the chosen `flight_delays.csv` dataset.

Components:
- MinIO (S3-compatible) object store
- Ingestion service (FastAPI) -- uploads `flight_delays.csv` to MinIO which is a raw-data bucket
- Processor microservice (FastAPI + PySpark) -- exposes /process endpoint for running batch processing which reads recent raw file, aggregates, writes parquet snapshot to MinIO a processed-data bucket
- Scheduler microservice (APScheduler) -- starts ingestion and processing on an interval; defaults to 90 days (7776000 seconds) (quarter retainment)

## Run it locally

1. Place `flight_delays.csv` in the repo `data/` folder (create the folder if missing):
   ```bash
   mkdir -p data
   cp /path/to/flight_delays.csv data/flight_delays.csv
   ```

2. Build and run with Docker Compose:
   ```bash
   docker-compose up --build
   ```
   - MinIO console: http://localhost:9001 (user/minioadmin)
   - Ingestion API: http://localhost:8000
   - Processor API: http://localhost:8001

3. The scheduler will initiate a run on startup and every quarter by default. For testing purposes, set `SCHEDULE_INTERVAL_SECONDS` to a smaller value in `docker-compose.yml`

## A few things to note

- The processor leads to an installation of Java inside its image to run PySpark in locally.
- For production purposes: you may consider replacing MinIO with cloud S3, using Airflow for orchestration, using a Spark cluster instead of local-mode, and storing secrets in a secret manager.
# batch-processing-based-data-architecture-for-a-data-intensive-application
