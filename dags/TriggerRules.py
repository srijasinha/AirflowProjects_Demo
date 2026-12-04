#Example of branch and trigger rules
from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator,BranchPythonOperator

def choose():
    5 >= 5
    if 5>=5:
        return "succes"
    else:
        return "Failure"

def sucess_t():
    num= 3
    result = num * 4
    return ("Sucess task completed",result)

def failure():
    print("This is faliure task")
    return "Failure completed"

def final_task():
    print("this is final task of trigger rules")
    return "Final task completed"

@dag(
    dag_id = "Trigger_rules"
)

def Trigger_rules_dag():
    branch_task = BranchPythonOperator(
        task_id = "Branch_task",
        python_callable=choose
    )

    sucess_task = PythonOperator(
        task_id = "succes",
        python_callable=sucess_t,
        
    )

    failure_task = PythonOperator(
            task_id = "Failure",
            python_callable=failure
        )

    final = PythonOperator(
        task_id = "final_task",
        python_callable=final_task,
        trigger_rule = "none_failed"
    )

    branch_task >> [sucess_task,failure_task]  #branch task
    [sucess_task,failure_task] >> final #both sucess_task and failure_task are upstream of final.

Trigger_rules_dag()