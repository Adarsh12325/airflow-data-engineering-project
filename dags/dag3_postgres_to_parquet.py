from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd
import os

# ---------- Python Functions ----------

def check_table_exists_and_has_data(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    SELECT COUNT(*)
    FROM information_schema.tables
    WHERE table_name = 'transformed_employee_data'
    """
    table_exists = hook.get_first(sql)[0] > 0

    if not table_exists:
        raise ValueError("Table transformed_employee_data does not exist")

    count = hook.get_first("SELECT COUNT(*) FROM transformed_employee_data")[0]

    if count == 0:
        raise ValueError("Table transformed_employee_data is empty")

    return count


def export_to_parquet(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')

    df = hook.get_pandas_df("SELECT * FROM transformed_employee_data")

    execution_date = context['ds']
    output_dir = '/opt/airflow/output'
    os.makedirs(output_dir, exist_ok=True)

    file_path = f"{output_dir}/transformed_employee_data_{execution_date}.parquet"

    df.to_parquet(
        file_path,
        engine='pyarrow',
        compression='snappy',
        index=False
    )

    file_size = os.path.getsize(file_path)

    return {
        "file_path": file_path,
        "rows": len(df),
        "file_size_bytes": file_size
    }


def validate_parquet_file(**context):
    ti = context['ti']
    metadata = ti.xcom_pull(task_ids='export_to_parquet')

    df = pd.read_parquet(metadata['file_path'], engine='pyarrow')

    expected_columns = {
        'id', 'name', 'city', 'full_info',
        'age_group', 'salary_category', 'year_joined'
    }

    if set(df.columns) != expected_columns:
        raise ValueError("Parquet schema validation failed")

    return "Parquet file validated successfully"


# ---------- DAG Definition ----------

with DAG(
    dag_id='postgres_to_parquet_export',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@weekly',
    catchup=False,
    tags=['export', 'parquet']
) as dag:

    check_table_task = PythonOperator(
        task_id='check_table',
        python_callable=check_table_exists_and_has_data,
        provide_context=True
    )

    export_task = PythonOperator(
        task_id='export_to_parquet',
        python_callable=export_to_parquet,
        provide_context=True
    )

    validate_task = PythonOperator(
        task_id='validate_parquet',
        python_callable=validate_parquet_file,
        provide_context=True
    )

    check_table_task >> export_task >> validate_task
