import pytest
from airflow.models import DagBag
from airflow.utils.dag_cycle_tester import check_cycle

DAG_ID = "csv_to_postgres_ingestion"


def test_dag1_loaded():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    assert DAG_ID in dagbag.dags
    assert dagbag.import_errors == {}


def test_dag1_task_count():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    assert len(dag.tasks) == 3


def test_dag1_task_ids():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    task_ids = [task.task_id for task in dag.tasks]

    assert "create_postgres_table" in task_ids
    assert "truncate_table" in task_ids
    assert "load_csv_to_postgres" in task_ids


def test_dag1_dependencies():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)

    create = dag.get_task("create_postgres_table")
    truncate = dag.get_task("truncate_table")
    load = dag.get_task("load_csv_to_postgres")

    assert truncate.task_id in create.downstream_task_ids
    assert load.task_id in truncate.downstream_task_ids


def test_dag1_schedule():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    assert dag.schedule_interval == "@daily"


def test_dag1_no_cycles():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    check_cycle(dag)
