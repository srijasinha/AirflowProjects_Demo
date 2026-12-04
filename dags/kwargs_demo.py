from airflow.sdk import dag
from datetime import datetime
from airflow.providers.standard.operators.python import PythonOperator


# **kwargs receives keyword arguments as a dictionary
def python_kwargs_demo(**krwgs):

    print(krwgs["name"])
    print(krwgs["age"])
    print(krwgs["city"])


@dag(
    dag_id="KwargsDemo",
    start_date=datetime(2026, 9, 20),
    schedule="@daily",
    catchup=False
)
def krwgs_dag():

    run_this = PythonOperator(
        task_id="RunDemo",
        python_callable=python_kwargs_demo,
        op_kwargs={
            "name": "srija",
            "age": 22,
            "city": "Patna"
        }
    )
    run_this

krwgs_dag()