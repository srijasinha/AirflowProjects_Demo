from airflow.sdk import dag
from datetime import datetime
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.standard.operators.python import PythonOperator


# A Hook is a Python interface provided by Airflow
# to connect to and communicate with an external system.

def read_mysql_data():

    target_hook = MySqlHook(mysql_conn_id="mysql_conn_target")

    get_records = target_hook.get_records( "SELECT * FROM Emp_Target")
    first_records = target_hook.get_first("SELECT * FROM   WHERE Id = 1")
    print("All Records:", get_records)
    print("First Record:", first_records)
    target_hook.run("""CREATE TABLE IF NOT EXISTS Hooks_Table_Demo (
            ID INT,
            Name VARCHAR(100),
            Age INT
        )
        """
    )
    rows = [
        (1, "Srija",33),
        (2, "Rahul",53),
        (3, "Amit",77)
    ]
    target_hook.insert_rows(
        table="Hooks_Table_Demo",
        rows=rows,
        target_fields=["ID", "Name","Age"]
    )
    print("Data inserted successfully")


@dag(
    dag_id="hooks_demo",
    start_date=datetime(2026, 9, 20),
    schedule="@daily",
    catchup=False
)
def mysql_hook_dag():

    read_data = PythonOperator(
        task_id="read_mysql_data",
        python_callable=read_mysql_data
    )

mysql_hook_dag()