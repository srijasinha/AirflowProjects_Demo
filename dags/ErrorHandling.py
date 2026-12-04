from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta


def my_task():
    print("Running my task")
    print("Sucessfully run")
    #raise Exception("Something went wrong!")



def failure_callback(context):
    print("TASK FAILED!")
    print("Task:", context["ti"].task_id)


def success_callback(context):
    print("TASK SUCCESS!")


@dag(
    dag_id="Error_Handling_Demo",
    start_date=datetime(2026, 9, 20)
)
def error_handling_dag():

    task = PythonOperator(
        task_id="my_task",
        python_callable=my_task,
        retries=2,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=5),
        on_failure_callback=failure_callback,
        on_success_callback=success_callback
    )
    task


error_handling_dag()