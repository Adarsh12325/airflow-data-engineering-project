from airflow.models import DagBag


def test_all_dags_loaded():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    assert dagbag.import_errors == {}


def test_required_dags_present():
    dagbag = DagBag(dag_folder="dags", include_examples=False)

    expected_dags = {
        "csv_to_postgres_ingestion",
        "data_transformation_pipeline",
        "postgres_to_parquet_export",
        "conditional_workflow_pipeline",
        "notifications_failure_handling_pipeline",
    }

    assert expected_dags.issubset(set(dagbag.dags.keys()))
