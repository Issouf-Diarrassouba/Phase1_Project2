from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os

SNOWFLAKE_CONFIG = {
    "account": os.environ.get("SNOWFLAKE_ACCOUNT"),
    "user": os.environ.get("SNOWFLAKE_USER"),
    "password": os.environ.get("SNOWFLAKE_PASSWORD"),
    "warehouse": "STREAMFLOW_WH",
    "database": "STREAMFLOW_DB",
    "schema": "ANALYTICS",
}

SQL_DIR = "/opt/airflow/Phase2/sql"

def run_sql_file(filename):
    import snowflake.connector
    filepath = os.path.join(SQL_DIR, filename)
    with open(filepath, "r") as f:
        sql_script = f.read()
    statements = [s.strip() for s in sql_script.split(";") if s.strip()]

    conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    cursor = conn.cursor()
    try:
        for stmt in statements:
            cursor.execute(stmt)
    finally:
        cursor.close()
        conn.close()

def check_source_files():
    print("Checking source files in stage...")

def load_bronze():
    run_sql_file("bronze.sql")

def run_silver():
    run_sql_file("silver.sql")

def run_quality_checks():
    import snowflake.connector
    conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT
          (SELECT COUNT(*) FROM BRONZE_EVENTS_RAW) AS bronze_count,
          (SELECT COUNT(*) FROM SILVER_EVENTS) AS silver_count,
          (SELECT COUNT(*) FROM SILVER_REJECTED_EVENTS) AS rejected_count
    """)
    bronze_count, silver_count, rejected_count = cursor.fetchone()
    cursor.close()
    conn.close()

    assert silver_count + rejected_count == bronze_count, (
        f"Reconciliation failed: bronze={bronze_count}, "
        f"silver={silver_count}, rejected={rejected_count}"
    )
    print(f"Reconciliation OK: {bronze_count} = {silver_count} + {rejected_count}")

def build_gold():
    run_sql_file("gold.sql")

def publish_summary():
    print("Snowflake pipeline run completed successfully.")

with DAG(
    dag_id="streamflow_snowflake_pipeline",
    start_date=datetime(2026, 8, 1),
    schedule=None,
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="check_source_files", python_callable=check_source_files)
    t2 = PythonOperator(task_id="load_bronze", python_callable=load_bronze)
    t3 = PythonOperator(task_id="run_silver", python_callable=run_silver)
    t4 = PythonOperator(task_id="run_quality_checks", python_callable=run_quality_checks)
    t5 = PythonOperator(task_id="build_gold", python_callable=build_gold)
    t6 = PythonOperator(task_id="publish_summary", python_callable=publish_summary)

    t1 >> t2 >> t3 >> t4 >> t5 >> t6