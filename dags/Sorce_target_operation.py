from airflow.sdk import dag, task
from datetime import datetime
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


@dag(
    dag_id="move_data_sql_to_sql",
)

def move_data_dag():

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="mysql_conn_target",
        sql="""
            CREATE TABLE IF NOT EXISTS Emp_Target (
                Id INT AUTO_INCREMENT PRIMARY KEY,
                Name VARCHAR(50) NOT NULL,
                City VARCHAR(50),
                Gender CHAR(1)
            );
        """
    )

    @task
    def move_data():

        source_hook = MySqlHook(mysql_conn_id="my_sql_conn")
        target_hook = MySqlHook(mysql_conn_id="mysql_conn_target")

        
        source_data = source_hook.get_records("""SELECT *  FROM Employee""")

        if source_data:
            target_hook.insert_rows(
                table="Emp_Target",
                rows=source_data,
                target_fields=[
                    "Id",
                    "Name",
                    "City",
                    "Gender"
                ],
                commit_every=1000
            )
        else:
            print("No data found in source table.")

    move_data_task = move_data()

move_data_dag()