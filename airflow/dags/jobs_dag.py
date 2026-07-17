from datetime import datetime, timedelta
from airflow.sdk import dag, task
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator

config = {
    "dag_1": {
        "schedule_interval": None,
        "start_date": datetime(2026, 6, 14),
        "table_name": "table_name_1",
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

        def check_table_exist_task():
            # logic for checking the table
            check = True
            if check == True:
                return "insert_new_row"
            else:
                return "create_table"
            pass

        run_print = print_task(dag_id, dag_conf["table_name"])

        get_current_user = BashOperator(
            task_id="get_current_user", bash_command="whoami"
        )

        check_table_exist = BranchPythonOperator(
            task_id="check_table_exist", python_callable=check_table_exist_task
        )
        create_table = EmptyOperator(task_id="create_table")
        insert_new_row = EmptyOperator(
            task_id="insert_new_row", trigger_rule="none_failed"
        )
        query_the_table = EmptyOperator(task_id="query_the_table")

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
