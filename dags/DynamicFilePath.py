from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime


@dag(
    dag_id="Read_File_Path"
)
def read_file_dag():

    def read_file(file_path):
        with open(file_path, "r") as r:
            data = r.read()

        print("File data:", data)

    read_task = PythonOperator(
        task_id="read_file",
        python_callable=read_file,
        op_kwargs={
            "file_path" : "/opt/airflow/data/basic-data_24022026.csv"
        }
    )

read_file_dag()