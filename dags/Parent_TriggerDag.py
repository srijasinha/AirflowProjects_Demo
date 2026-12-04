from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

@dag(
    dag_id = "ParentTriggerDag"
)
def Parent_Trigger_Dag():
    parent_task = TriggerDagRunOperator(
        task_id ="Parent_task",
        trigger_dag_id = "child_dag"
    )

Parent_Trigger_Dag()