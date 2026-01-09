from airflow.models import BaseOperator
from plugins.hooks.postgres_csv_hook import PostgresCSVHook


class CsvToPostgresOperator(BaseOperator):

    def __init__(
        self,
        table_name,
        csv_path,
        postgres_conn_id="postgres_default",
        **kwargs
    ):
        super().__init__(**kwargs)
        self.table_name = table_name
        self.csv_path = csv_path
        self.postgres_conn_id = postgres_conn_id

    def execute(self, context):
        hook = PostgresCSVHook(self.postgres_conn_id)
        hook.create_table(self.table_name)
        hook.truncate_table(self.table_name)
        hook.load_csv(self.table_name, self.csv_path)
