from airflow.models.baseoperator import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.context import Context


class PostgreSQLCountRowsOperator(BaseOperator):
    def __init__(self, task_id, conn_id, table_name, **kwargs):
        super().__init__(task_id=task_id, **kwargs)
        self.conn_id = conn_id
        self.table_name = table_name

    def execute(self, context: Context):
        pg_hook = PostgresHook(postgres_conn_id=self.conn_id)
        query = f"""SELECT COUNT(*) FROM {self.table_name};"""
        result = pg_hook.get_first(sql=query)
        return result
