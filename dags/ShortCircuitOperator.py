from airflow.sdk import dag,task
from datetime import datetime
from airflow.providers.standard.operators.python import ShortCircuitOperator,PythonOperator

#ShortCircuit is used when condition is always true

def check_data():
    num = 120
    if num> 120:
        return True
    else:
        return False

@dag(
    dag_id ="Short_Circuit_Operator"
)

def ShortCurcit_dag():
    task_operator = ShortCircuitOperator(
        task_id = "shortCircit_check",
        python_callable = check_data
    )

    process = PythonOperator(
            task_id = "process_data",
            python_callable=  lambda: print("process_data")
    )

    task_operator >> process

ShortCurcit_dag()