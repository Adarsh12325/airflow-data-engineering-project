from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd


class PostgresCSVHook(PostgresHook):
    def __init__(self, postgres_conn_id="postgres_default"):
        super().__init__(postgres_conn_id=postgres_conn_id)

    def create_table(self, table_name):
        sql = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id SERIAL PRIMARY KEY,
            name TEXT,
            amount FLOAT
        );
        """
        self.run(sql)

    def truncate_table(self, table_name):
        self.run(f"TRUNCATE TABLE {table_name};")

    def load_csv(self, table_name, csv_path):
        df = pd.read_csv(csv_path)
        engine = self.get_sqlalchemy_engine()
        df.to_sql(
            table_name,
            engine,
            if_exists="append",
            index=False
        )
