from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import logging


def Xcom_Push(**kwargs):
    number = 100

    kwargs["ti"].xcom_push(
        key="my_number",
        value=number
    )

    logging.info("XCom pushed: %s", number)


def Xcom_Pull(**kwargs):

    result = kwargs["ti"].xcom_pull(
        task_ids="Xcom_push",
        key="my_number"
    )

    logging.info("XCom value received: %s", result)


@dag(
    dag_id="Xcom_Demo"
)
def Xcom_dag():

    push_task = PythonOperator(
        task_id="Xcom_push",
        python_callable=Xcom_Push
    )

    pull_task = PythonOperator(
        task_id="Xcom_pull",
        python_callable=Xcom_Pull
    )

    push_task >> pull_task


Xcom_dag()