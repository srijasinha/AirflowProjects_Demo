import sys
import os
from datetime import datetime

from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))

sys.path.insert(0, CURRENT_DIR)

# Import all four PySpark jobs
from PysparkJobs.ExtractData import main as extract_main
from PysparkJobs.ValidateStg_Data import main as validate_main
from PysparkJobs.TransformData import main as transform_main
from PysparkJobs.LoadData import main as loadFinalData_main


# Failure callback
def trigger_failure_dag(context):

    task_instance = context.get("task_instance")

    conf = {
        "dag_id": task_instance.dag_id,
        "task_id": task_instance.task_id,
        "execution_date": str(context.get("logical_date")),
        "error": str(context.get("exception"))
    }

    trigger = TriggerDagRunOperator(
        task_id="trigger_failure_handler",
        trigger_dag_id="failure_handler",
        conf=conf,
        wait_for_completion=False
    )

    trigger.execute(context)


# Parent DAG
@dag(
    dag_id="Retail_Sales_Pipeline",
    start_date=datetime(2026, 11, 11),
    schedule=None,
    catchup=False,
    on_failure_callback=trigger_failure_dag,
    tags=["retail", "ETL"]
)

def retail_sales_pipeline():

    # 1. Extract data
    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_main
    )

    # 2. Validate data
    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_main
    )

    # 3. Transform data
    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_main
    )

    # 4. Load final data
    load = PythonOperator(
        task_id="load_final_data",
        python_callable=loadFinalData_main
    )

    # Execute sequentially
    extract >> validate >> transform >> load


retail_sales_pipeline()
