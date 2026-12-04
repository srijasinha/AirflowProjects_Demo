import logging
from datetime import datetime
from airflow.sdk import dag, task


@dag(
    dag_id="failure_handler",
    tags=["failure", "monitoring"]
)
def failure_handler():

    @task
    def handle_failure(**context):

        # Get details from parent DAG
        conf = context["dag_run"].conf or {}

        dag_id = conf.get("dag_id")
        task_id = conf.get("task_id")
        execution_date = conf.get("execution_date")
        error = conf.get("error")

        # Print failure details
        logging.error("ETL PIPELINE FAILED")
        logging.error(f"DAG ID: {dag_id}")
        logging.error(f"Task ID: {task_id}")
        logging.error(f"Execution Date: {execution_date}")
        logging.error(f"Error: {error}")

        logging.error(
            "Please check the task logs and fix the issue."
        )

    handle_failure()


failure_handler()
