from airflow.sdk import dag,task
from datetime import datetime
from airflow.providers.standard.operators.python import  BranchPythonOperator,PythonOperator


def branch_Operator():
    num = 101
    if num>10:
       return "Sucuess"
    else:
       return "Fail"

@dag(
    dag_id = "Python_Branch_Operator"
)

def branch_dag():
    branch_task = BranchPythonOperator(
                task_id = "branch_Python_task",
                python_callable = branch_Operator
    )

    sucess_task = PythonOperator(
                    task_id = "Sucuess",
                    python_callable= lambda:print("Sucess")
        )

    faliure_task = PythonOperator(
                        task_id = "Fail",
                        python_callable= lambda:print("Fail")
            )
    
    branch_task >> [sucess_task,faliure_task]

branch_dag()