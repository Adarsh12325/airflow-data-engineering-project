from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime

# ---------- Python Functions ----------

def create_transformed_table():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS transformed_employee_data (
        id INT,
        name VARCHAR(100),
        city VARCHAR(100),
        full_info VARCHAR(200),
        age_group VARCHAR(20),
        salary_category VARCHAR(20),
        year_joined INT
    );
    """
    hook.run(sql)


def transform_and_load():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("TRUNCATE TABLE transformed_employee_data;")

    cursor.execute("""
        SELECT id, name, age, city, salary, join_date
        FROM raw_employee_data
    """)
    rows = cursor.fetchall()

    processed = 0

    for row in rows:
        id, name, age, city, salary, join_date = row

        # Age group logic
        if age < 30:
            age_group = 'Young'
        elif age < 50:
            age_group = 'Mid'
        else:
            age_group = 'Senior'

        # Salary category logic
        if salary < 50000:
            salary_category = 'Low'
        elif salary < 80000:
            salary_category = 'Medium'
        else:
            salary_category = 'High'

        year_joined = join_date.year
        full_info = f"{name} - {city}"

        cursor.execute(
            """
            INSERT INTO transformed_employee_data
            (id, name, city, full_info, age_group, salary_category, year_joined)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (id, name, city, full_info, age_group, salary_category, year_joined)
        )

        processed += 1

    conn.commit()
    cursor.close()

    return {
        "rows_processed": processed,
        "status": "success"
    }

# ---------- DAG Definition ----------

with DAG(
    dag_id='data_transformation_pipeline',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['transformation', 'postgres']
) as dag:

    create_table_task = PythonOperator(
        task_id='create_transformed_table',
        python_callable=create_transformed_table
    )

    transform_task = PythonOperator(
        task_id='transform_and_load_data',
        python_callable=transform_and_load
    )

    create_table_task >> transform_task
