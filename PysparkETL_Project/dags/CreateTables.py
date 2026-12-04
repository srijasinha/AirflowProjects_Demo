from airflow.sdk import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag(
    dag_id = "PysparkTables",
        template_searchpath=[
                "/opt/airflow/PysparkETL_Project/sql"]
)

def CreateTable():
    createtables = SQLExecuteQueryOperator(
            task_id = "CreateTables",
            conn_id = "my_sql_conn",
            sql="CreateTable.sql"
        )
    createtables

CreateTable()