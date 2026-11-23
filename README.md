# Weather Data Platform

A batch ELT pipeline on AWS and Snowflake. A scheduled Lambda pulls hourly weather for three cities into S3, Airflow loads the raw JSON into Snowflake, and dbt turns it into a tested star schema.

**Stack:** AWS Lambda · EventBridge · S3 · Snowflake · dbt · Apache Airflow · Docker

> Part of my portfolio at **[devanshi4.github.io](https://devanshi4.github.io)**

## Highlights

- **Safe to re-run at every layer:** S3 overwrites, `COPY INTO` skips loaded files, and dbt keeps only the latest version of each hour.
- **Incremental by design:** the fact table only processes new rows, so run time stays flat as history grows.
- **Nested JSON to a star schema:** parallel hourly arrays become one clean row per city per hour, tested between layers.

---

## The problem

Weather APIs return deeply nested JSON: one object per city, with each measure stored as a separate array indexed by hour. Analysts need one clean row per city per hour, and the pipeline has to be safe to re-run after a failure without creating duplicates.

## How it works

```mermaid
flowchart LR
    A[Open-Meteo API] -->|daily, EventBridge| B[AWS Lambda]
    B -->|raw JSON, partitioned by date and city| C[(Amazon S3)]
    C -->|COPY INTO, run by Airflow| D[(Snowflake RAW)]
    D --> E[dbt staging<br/>flatten JSON]
    E --> F[dbt marts<br/>fact + dimensions]
    F --> G[(Snowflake ANALYTICS)]
```

1. **Extract.** `lambda_function.py` runs daily and writes one JSON file per city to `s3://<bucket>/raw/weather/pull_date=YYYY-MM-DD/city=<name>.json`.
2. **Load.** The Airflow DAG runs `COPY INTO` from an S3 stage into a single `VARIANT` column, keeping the source file path.
3. **Transform.** dbt flattens the hourly arrays into rows, then builds `fct_weather_hourly`, `dim_city` and `dim_date`.
4. **Test.** dbt tests check keys are unique and not null, and that every fact row points to a real city.

## Design decisions

- **Safe to re-run at every layer.** Each S3 object key is fixed per city and day, so a re-run overwrites instead of adding a copy. `COPY INTO` skips files it has already loaded. The fact model keeps only the latest version of each city/hour with `qualify row_number() ... = 1`.
- **Incremental fact table.** `fct_weather_hourly` only processes rows loaded after the newest row it already has, then merges on a surrogate key. Run time stays flat as history grows.
- **Raw data stays untouched.** The original JSON lives in S3 and in the `RAW` schema, so the whole warehouse can be rebuilt if a transformation bug is found.
- **City from the file path.** The API response has no city name, so staging parses it from the S3 path captured by `METADATA$FILENAME`.
- **Key-pair authentication for Snowflake.** dbt connects with a private key mounted at runtime, kept out of the repository.

## Data model

| Table | Grain | Columns |
|---|---|---|
| `fct_weather_hourly` | one row per city per hour | `weather_key`, `city`, `date_day`, `observed_at`, `temperature_c`, `humidity_pct`, `wind_speed`, `precipitation` |
| `dim_city` | one row per city | `city`, `latitude`, `longitude`, `timezone` |
| `dim_date` | one row per day | `date_day`, `year`, `month`, `day_of_month`, `day_name` |

## Run it locally

You need Docker, an AWS account with an S3 bucket, and a Snowflake account set up for key-pair authentication.

1. Create a `.env` file with `S3_BUCKET`, `AWS_REGION` and the `SNOWFLAKE_*` variables referenced in `dbt/profiles.yml`.
2. Put your Snowflake private key at `keys/rsa_key.p8`. This folder is git-ignored.
3. Pull today's data into S3 without deploying the Lambda:

   ```bash
   python api.py
   ```

4. Build and test the models:

   ```bash
   docker compose run --rm dbt run
   ```

   ```bash
   docker compose run --rm dbt test
   ```

5. Start Airflow from `airflow-weather/` with `docker compose up` and trigger the `weather_pipeline` DAG.

## Project structure

```
├── lambda_function.py          # Lambda extractor: API -> S3
├── api.py                      # Same extractor, runnable locally
├── airflow-weather/
│   ├── dags/weather_pipeline.py  # COPY INTO, then dbt steps
│   └── docker-compose.yaml
├── dbt/
│   ├── models/staging/         # stg_weather: flattens the raw JSON
│   └── models/marts/           # fact, dimensions and tests
├── dbt.Dockerfile
└── docker-compose.yml          # runs dbt in a container
```

## Status and next steps

- The DAG loads raw data into Snowflake. dbt currently runs from its own container. The DAG's dbt steps are placeholders, and wiring them to that container is the next step.
- Add source freshness checks so a missed Lambda run raises an alert.
- Define the Lambda, EventBridge rule and S3 bucket in Terraform instead of setting them up by hand.

---

Built by **Devanshi Pandya** · [Portfolio](https://devanshi4.github.io) · [LinkedIn](https://www.linkedin.com/in/devanshi4/)
