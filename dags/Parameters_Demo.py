from airflow.sdk import dag,task
from airflow.providers.standard.operators.python import PythonOperator
from airflow.models import Param


def send_param(**kwargs):
    department = kwargs["params"]["department"]
    student = kwargs["params"]["name"]
    print(department)
    print(student)
    

@dag(
    dag_id = "Send_Params_value",
    params = {
                "department": Param(
                 "MBA",
                 type = "string"
                ),
                "name": Param(
                    "Anu",
                 type = "string")      
            }
)
def Params_Dag():
    send_params= Param(
        task_id = "send_param",
        python_callable = send_param
        
    )
    send_params

Params_Dag()