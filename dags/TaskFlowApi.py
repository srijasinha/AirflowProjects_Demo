from airflow.sdk import dag, task
from airflow.providers.standard.operators.python import PythonOperator

@dag(
    dag_id = "TaskApi_Dag"
)
def TaskApiFlow_dag():
    @task
    def get_num():
        return 100

    @task
    def multily_num(number):
        result = number *2
        print(result)

    number = get_num()

    multily_num(number)

TaskApiFlow_dag()