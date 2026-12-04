#EmptyOperator is used when you want a task in the DAG that does not perform any actual work
from airflow.sdk import dag
from airflow.providers.standard.operators.empty import EmptyOperator

@dag(
    dag_id = "Empty_Operator"
)
def empty_Operator_dag():
    task_start = EmptyOperator(
        task_id ="start"
        )
    task_end = EmptyOperator(
            task_id ="end"
            )
    task_start >> task_end

empty_Operator_dag()