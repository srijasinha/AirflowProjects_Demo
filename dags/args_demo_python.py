from airflow.sdk import dag
from datetime import datetime
from airflow.providers.standard.operators.python import PythonOperator


def python_Args_demo(name,age,city):
    print("Name: ",name)
    print("Age: ", age)
    print("City: " ,city)

@dag(
    dag_id="ArgsDemo",
    start_date=datetime(2026, 9, 20),
    catchup=False
)
def arwgs_dag():

    run_this = PythonOperator(
        task_id="RunDemo",
        python_callable=python_Args_demo,
        op_args=["Srija",23,"Patna"]
    )
    run_this

arwgs_dag()