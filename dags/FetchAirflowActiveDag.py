import datetime
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator

from plugins.airflow_api_hook import AirflowApiHook


def _fetch_active_dags(templates_dict, **context):
    conn_id = templates_dict['conn_id']
    logger = logging.getLogger(__name__)
    api_hook = AirflowApiHook(conn_id=conn_id)
    active_dags = api_hook.get_dags(only_active=True, is_unpaused=True)

    logger.info("Active DAGs: %s", active_dags)

with DAG(
    dag_id="FetchAirflowActiveDag",
    schedule_interval="@once",
    start_date=datetime.datetime(2025, 11, 10),
    catchup=False,
) as dag:

    fetch_active_dags_task = PythonOperator(
        task_id="fetch_active_dags",
        python_callable=_fetch_active_dags,
        templates_dict={
            "conn_id": "airflow_monitor_user"
        }
    )


