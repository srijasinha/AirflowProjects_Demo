from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime
import logging

def log_pipeline_failure(context):
    ti = context.get("task_instance")
    error = context.get("exception")

    logging.error("ETL PIPELINE FAILED")
    logging.error("DAG: %s", ti.dag_id)
    logging.error("Task: %s", ti.task_id)
    logging.error("Error reason: %s", error)
    logging.error("Log URL: %s", ti.log_url)


@dag(
    dag_id="Master_ETL_Pipeline",
    schedule="0 9 * * *",  # Every day at 9 AM
    on_failure_callback=log_pipeline_failure


)
def master_pipeline():

    sql_table_create = TriggerDagRunOperator(
        task_id="run_final_load",
        trigger_dag_id="CreateTableETLProject",
        wait_for_completion=True
    )

    ingestion = TriggerDagRunOperator(
        task_id="run_ingestion",
        trigger_dag_id="FileIngestion",
        wait_for_completion=True
    )

    cleaning = TriggerDagRunOperator(
        task_id="run_cleaning",
        trigger_dag_id="CleaningData",
        wait_for_completion=True
    )

    transformation = TriggerDagRunOperator(
        task_id="run_transformation",
        trigger_dag_id="TransformData",
        wait_for_completion=True
    )

    sql_table_create>>ingestion >> cleaning >> transformation 


master_pipeline()