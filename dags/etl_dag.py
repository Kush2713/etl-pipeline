from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

import sys
import psycopg2

# Add project root directory to Python path
sys.path.append("/opt/airflow/project")

from etl_pipeline import run_etl


# =====================================================
# SECOND TASK
# =====================================================

def log_row_count():

    conn = psycopg2.connect(
        host="host.docker.internal",
        port=5433,
        dbname="postgres",
        user="postgres",
        password="postgres"
    )

    cursor = conn.cursor()

    cursor.execute("""
        SELECT COUNT(*)
        FROM analytics_db.sales_summary
    """)

    count = cursor.fetchone()[0]

    print("\n==========================")
    print(f"Warehouse Row Count: {count}")
    print("==========================\n")

    cursor.close()
    conn.close()


# =====================================================
# DAG CONFIG
# =====================================================

default_args = {
    "owner": "kushagra",
    "start_date": datetime(2024, 1, 1),
    "retries": 1
}


with DAG(
    dag_id="incremental_sales_etl",
    default_args=default_args,
    schedule="*/5 * * * *",
    catchup=False,
    description="Incremental Sales ETL Pipeline"
) as dag:

    # Task 1
    etl_task = PythonOperator(
        task_id="run_incremental_etl",
        python_callable=run_etl
    )

    # Task 2
    log_count_task = PythonOperator(
        task_id="log_row_count",
        python_callable=log_row_count
    )

    # Task Dependency
    etl_task >> log_count_task