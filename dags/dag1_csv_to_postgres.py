from airflow import DAG
from datetime import datetime
from plugins.operators.csv_to_postgres_operator import CsvToPostgresOperator

with DAG(
    dag_id='csv_to_postgres_ingestion',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['csv', 'postgres', 'ingestion']
) as dag:

    create_postgres_table = CsvToPostgresOperator(
        task_id='create_postgres_table',
        table_name='raw_employee_data',
        csv_path='/opt/airflow/data/input.csv'
    )

    truncate_table = CsvToPostgresOperator(
        task_id='truncate_table',
        table_name='raw_employee_data',
        csv_path='/opt/airflow/data/input.csv'
    )

    load_csv_to_postgres = CsvToPostgresOperator(
        task_id='load_csv_to_postgres',
        table_name='raw_employee_data',
        csv_path='/opt/airflow/data/input.csv'
    )

    create_postgres_table >> truncate_table >> load_csv_to_postgres
