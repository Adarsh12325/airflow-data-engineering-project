from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.email import send_email
from datetime import datetime, timedelta

# ---------- Failure Notification ----------

def notify_failure(context):
    print("FAILURE HANDLED")
    print(f"DAG: {context['dag'].dag_id}")
    print(f"Task: {context['task_instance'].task_id}")
    print(f"Log URL: {context['task_instance'].log_url}")


# ---------- Task Functions ----------

def successful_task():
    print("This task runs successfully.")

def failing_task():
    raise Exception("Intentional failure to test alerts")

# ---------- Default Args ----------

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(seconds=20),
    'email_on_failure': False,
    'email_on_retry': False,
    'on_failure_callback': notify_failure
}


# ---------- DAG Definition ----------

with DAG(
    dag_id='notifications_failure_handling_pipeline',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=['alerts', 'failure', 'production']
) as dag:

    start = EmptyOperator(task_id='start')

    success_task = PythonOperator(
        task_id='success_task',
        python_callable=successful_task
    )

    failure_task = PythonOperator(
        task_id='failure_task',
        python_callable=failing_task
    )

    end = EmptyOperator(task_id='end')

    # ---------- Dependencies ----------

    start >> success_task >> failure_task >> end
