from airflow.sdk import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag(
    dag_id = "Jina_Templeting_Demo",
)

def add_column():

    add_column_task = SQLExecuteQueryOperator(
        task_id="JoiningDate",
        conn_id="my_sql_conn",
        sql="""
            ALTER TABLE Employee
            ADD COLUMN JoiningDate Date;
        """
    )   

    update_data = SQLExecuteQueryOperator(
            task_id="updatedata",
            conn_id="my_sql_conn",
            sql="""
                UPDATE Employee
                SET JoiningDate = "2019-03-9"
                WHERE Id = 1;
            """
        )   
    Jinja_task = SQLExecuteQueryOperator(
        task_id = "jinaTempleting",
        conn_id = "my_sql_conn",
        sql =""" 
            select  * from Employee where 
            JoiningDate  = '{{ds}}'
            """
    )

    add_column_task>>update_data>>Jinja_task

add_column()