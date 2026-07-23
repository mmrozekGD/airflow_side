from datetime import datetime, timedelta
from airflow.sdk import dag, task
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from operators.postgre_sql_count_rows import PostgreSQLCountRowsOperator
import uuid

SQL_TO_CHECK_EXISTS = """SELECT * FROM information_schema.tables 
                        WHERE table_schema = %s
                        AND table_name = %s;"""

SQL_TO_CREATE_TABLE = """
                    CREATE TABLE IF NOT EXISTS {{ params.table_name }} (
                        custom_id UUID NOT NULL,
                        user_name VARCHAR(50) NOT NULL,
                        timestamp TIMESTAMP NOT NULL
                    );"""

SQL_TO_INSERT = """
                INSERT INTO {{params.table_name}} (custom_id,user_name,timestamp) VALUES
                (%s, %s, NOW());
"""

SQL_TO_SELECT = """
                SELECT COUNT(*) FROM {{params.table_name}};"""

config = {
    "dag_1": {
        "schedule_interval": None,
        "start_date": datetime(2026, 6, 14),
        "table_name": "my_user_logs_table",
    },
    "dag_2": {
        "schedule_interval": None,
        "start_date": datetime(2026, 6, 14),
        "table_name": "table_name_2",
    },
    "dag_3": {
        "schedule_interval": None,
        "start_date": datetime(2026, 6, 14),
        "table_name": "table_name_3",
    },
}

for item in config:
    dag_id = item
    dag_conf = config[item]
    my_dag = DAG(
        dag_id=dag_id,
        start_date=dag_conf["start_date"],
        schedule=dag_conf["schedule_interval"],
    )

    with my_dag:

        @task(task_id="print_task")
        def print_task(dag_id, database):
            print(f"{dag_id} start processing tables in database: {database}")

        def check_table_exist_task(sql_to_check_table_exist, table_name):
            # logic for checking the table
            check = True
            pg_hook = PostgresHook(postgres_conn_id="postgres_conn")
            query = pg_hook.get_first(
                sql_to_check_table_exist, parameters=("public", table_name)
            )
            print(f"query: {query}")
            if query:
                return "insert_new_row"
            else:
                return "create_table"

        # TODO: Task do insertowania zrobic

        run_print = print_task(dag_id, dag_conf["table_name"])

        # TODO: Ogarnac zeby to przesyyalo wartos xCoemme
        get_current_user = BashOperator(
            task_id="get_current_user", bash_command="whoami", do_xcom_push=True
        )

        check_table_exist = BranchPythonOperator(
            task_id="check_table_exist",
            python_callable=check_table_exist_task,
            op_args=[SQL_TO_CHECK_EXISTS, dag_conf["table_name"]],
        )
        create_table = SQLExecuteQueryOperator(
            task_id="create_table",
            conn_id="postgres_conn",
            sql=SQL_TO_CREATE_TABLE,
            params={"table_name": dag_conf["table_name"]},
        )

        insert_new_row = SQLExecuteQueryOperator(
            task_id="insert_new_row",
            conn_id="postgres_conn",
            trigger_rule="none_failed",
            sql=SQL_TO_INSERT,
            parameters=[
                "{{macros.uuid.uuid4()}}",
                "{{ti.xcom_pull(task_ids='get_current_user')}}",
            ],
            params={
                "table_name": dag_conf["table_name"],
            },
        )

        # Version 1
        # query_the_table = SQLExecuteQueryOperator(
        #     task_id="query_the_table",
        #     conn_id="postgres_conn",
        #     sql=SQL_TO_SELECT,
        #     params={
        #         "table_name": dag_conf["table_name"],
        #     },
        #     do_xcom_push=True,
        # )

        # Version 2
        query_the_table = PostgreSQLCountRowsOperator(
            task_id="query_the_table",
            conn_id="postgres_conn",
            table_name=dag_conf["table_name"],
        )

        @task(task_id="send_info")
        def send_info(ti=None, **context):
            run_id = context["run_id"]
            message = f"{run_id} ended"

            ti.xcom_push(key="completion_message", value=message)

        (
            run_print
            >> get_current_user
            >> check_table_exist
            >> [create_table, insert_new_row]
        )

        create_table >> insert_new_row

        insert_new_row >> query_the_table >> send_info()

        globals()[dag_id] = my_dag
