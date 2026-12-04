from airflow.sdk import dag
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.standard.operators.empty import EmptyOperator
from datetime import datetime


@dag(
    dag_id="file_sensor_demo"
    
)
def file_sensor_dag():

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="/opt/airflow/data/basic-data.csv",
        fs_conn_id="send_file",
        poke_interval=30,
        timeout=100
    )

    process_file = EmptyOperator(
        task_id="process_file"
    )

    wait_for_file >> process_file


file_sensor_dag()