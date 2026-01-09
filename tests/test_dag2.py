import pytest
from airflow.models import DagBag
from airflow.utils.dag_cycle_tester import check_cycle

DAG_ID = "data_transformation_pipeline"


def test_dag2_loaded():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    assert DAG_ID in dagbag.dags
    assert dagbag.import_errors == {}


def test_dag2_task_count():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    assert len(dag.tasks) == 2


def test_dag2_task_ids():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    task_ids = [task.task_id for task in dag.tasks]

    assert "create_transformed_table" in task_ids
    assert "transform_and_load_data" in task_ids


def test_dag2_dependencies():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)

    create = dag.get_task("create_transformed_table")
    transform = dag.get_task("transform_and_load_data")

    assert transform.task_id in create.downstream_task_ids


def test_dag2_schedule():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    assert dag.schedule_interval == "@daily"


def test_dag2_no_cycles():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    dag = dagbag.get_dag(DAG_ID)
    check_cycle(dag)
