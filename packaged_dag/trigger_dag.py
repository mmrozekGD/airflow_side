import os
import pprint
from datetime import datetime, timedelta
from pathlib import Path

from airflow.hooks.base import BaseHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task, task_group
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow"))
DATA_DIR = AIRFLOW_HOME / "data"

FILE_NAME = "run.txt"
DEFAULT_PATH = f"{DATA_DIR}/{FILE_NAME}"
EXTERNAL_DAG_ID = "dag_1"


@dag(dag_id="trigger_dag", schedule=None, start_date=datetime(2026, 6, 14))
def trigger_dag():
    templated_path = f"{{{{ var.value.get('run_rel_docker_path_variable', '{DEFAULT_PATH}') }}}}/{FILE_NAME}"

    file_sensor = FileSensor(
        task_id="wait_for_run_file",
        filepath=templated_path,
        poke_interval=10,
        deferrable=True,
        timeout=timedelta(minutes=2),
    )
    trigger_other_dag = TriggerDagRunOperator(
        task_id="trigger_other_dag",
        trigger_dag_id=EXTERNAL_DAG_ID,
        logical_date="{{ logical_date }}",
    )

    @task_group(group_id="cleanup_tg")
    def cleanup_tg():
        # TODO Do this task from Module 14
        wait_for_other_dag = ExternalTaskSensor(
            task_id="wait_for_other_dag",
            external_dag_id=EXTERNAL_DAG_ID,
            check_existence=True,
            deferrable=True,
            timeout=timedelta(minutes=2),
        )
        remove_run_file = BashOperator(
            task_id="remove_run_file", bash_command=f"rm {templated_path}"
        )

        @task(task_id="print_result_from_other_dag")
        def print_result_from_other_dag(ti=None, **context):
            # get id of "child" dagRun from own xCOM(entry made while triggering "child" DAG)
            triggered_run_id = ti.xcom_pull(
                task_ids="trigger_other_dag", key="trigger_run_id"
            )

            result = ti.xcom_pull(
                dag_id=EXTERNAL_DAG_ID,
                task_ids="send_info",
                key="completion_message",
                run_id=triggered_run_id,
            )
            print(f"The recived result is: {result}")

            print("CONTEXT")
            pprint.pprint(context)

        create_timestamp_file = BashOperator(
            task_id="create_timestamp_file",
            bash_command=f"touch {DATA_DIR}/finished_{{{{ ts_nodash }}}}.txt",  # Here should  probably some connection with templted_path but that woud require new varaible etc
        )

        (
            wait_for_other_dag
            >> print_result_from_other_dag()
            >> remove_run_file
            >> create_timestamp_file
        )

    @task(task_id="send_to_slack")
    def send_to_slack_task(conn_id):
        conn = BaseHook.get_connection(conn_id)
        extra_data = conn.extra_dejson
        slack_token = extra_data.get("token")
        client = WebClient(token=slack_token)

        try:
            client.chat_postMessage(
                channel="C0BK4J5MB0B", text="Hello from your app! :tada:"
            )
        except SlackApiError as e:
            print(e)
            assert e.response["error"]

    file_sensor >> trigger_other_dag >> cleanup_tg() >> send_to_slack_task("slack_conn")


trigger_dag()
