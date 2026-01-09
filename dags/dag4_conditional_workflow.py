from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime

# ---------- Branch Logic ----------

def choose_branch(**context):
    execution_date = context['execution_date']
    day_of_week = execution_date.weekday()  # Monday=0, Sunday=6

    if day_of_week in [0, 1, 2]:
        return 'weekday_task_1'
    elif day_of_week in [3, 4]:
        return 'endweek_task_1'
    else:
        return 'weekend_task_1'


# ---------- Dummy Work Functions ----------

def weekday_task():
    print("Running weekday task")

def endweek_task():
    print("Running end-of-week task")

def weekend_task():
    print("Running weekend task")


# ---------- DAG Definition ----------

with DAG(
    dag_id='conditional_workflow_pipeline',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['branching', 'conditional']
) as dag:

    start = EmptyOperator(task_id='start')

    branch = BranchPythonOperator(
        task_id='branch_decision',
        python_callable=choose_branch,
        provide_context=True
    )

    # Weekday branch
    weekday_task_1 = PythonOperator(
        task_id='weekday_task_1',
        python_callable=weekday_task
    )

    weekday_task_2 = PythonOperator(
        task_id='weekday_task_2',
        python_callable=weekday_task
    )

    # End-of-week branch
    endweek_task_1 = PythonOperator(
        task_id='endweek_task_1',
        python_callable=endweek_task
    )

    endweek_task_2 = PythonOperator(
        task_id='endweek_task_2',
        python_callable=endweek_task
    )

    # Weekend branch
    weekend_task_1 = PythonOperator(
        task_id='weekend_task_1',
        python_callable=weekend_task
    )

    weekend_task_2 = PythonOperator(
        task_id='weekend_task_2',
        python_callable=weekend_task
    )

    end = EmptyOperator(
        task_id='end',
        trigger_rule='none_failed_min_one_success'
    )

    # ---------- Task Dependencies ----------

    start >> branch

    branch >> weekday_task_1 >> weekday_task_2 >> end
    branch >> endweek_task_1 >> endweek_task_2 >> end
    branch >> weekend_task_1 >> weekend_task_2 >> end
