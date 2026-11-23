"""Daily load: copy new raw JSON from the S3 stage into Snowflake, then build and test the dbt models."""
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SQLExecuteQueryOperator
from airflow.operators.bash import BashOperator
from datetime import datetime

# COPY INTO skips files it has already loaded, so re-running the DAG never double-loads.
# METADATA$FILENAME keeps the source path, which is where the city name comes from.
COPY_INTO_SQL = """
COPY INTO WEATHER_DB.RAW.WEATHER_RAW (raw_json, source_file)
  FROM (
    SELECT $1, METADATA$FILENAME
    FROM @WEATHER_DB.RAW.WEATHER_STAGE
  )
  FILE_FORMAT = (TYPE = 'JSON')
  ON_ERROR = 'ABORT_STATEMENT';
"""

with DAG(
    dag_id="weather_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["weather", "production"],
) as dag:

    copy_into_snowflake = SQLExecuteQueryOperator(
        task_id="copy_into_snowflake",
        conn_id="snowflake_default",
        sql=COPY_INTO_SQL,
    )

    # Placeholders for now: dbt runs from its own container (see docker-compose.yml).
    # Next step is calling that container from these tasks.
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="echo 'STEP 2: Running dbt transformations...'",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="echo 'STEP 3: Running dbt tests...'",
    )

    copy_into_snowflake >> dbt_run >> dbt_test
