from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.operators.empty import EmptyOperator

@dag(
    dag_id = "child_dag"
)
def child_Trigger_Dag():
    start = EmptyOperator(
          task_id = "start"
    )


child_Trigger_Dag()