from airflow.sdk import dag
from datetime import datetime
from airflow.models import Variable
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.standard.operators.python import PythonOperator


def data_read():
    table_name ="Emp_Target"
    target_hook = MySqlHook(mysql_conn_id="mysql_conn_target")
    records = target_hook.get_records(f"select * from {table_name}")
    print(records)

@dag(
    dag_id ="Read_Data_Variable"
)
def Variable_Dag():
        variable_data_read = PythonOperator(
        task_id = "data_read",
        python_callable = data_read
        )
        variable_data_read  
Variable_Dag()