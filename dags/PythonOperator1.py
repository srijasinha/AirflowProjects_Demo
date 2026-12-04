from airflow.sdk import dag, task
from datetime import datetime
from airflow.providers.standard.operators.python import PythonOperator



def python_task(ds = None ,**krwgs):
            print("this is context of airflow")
            print(krwgs)
            print(ds)
            return ("shows in logs")


@dag(
    dag_id = "PythonOperator1" 
)

def pythonOperator_dag():
    run_this = PythonOperator(
                        task_id = "RunDemo",
                        python_callable= python_task
                )

    run_this

pythonOperator_dag()
