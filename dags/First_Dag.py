from airflow.sdk import dag, task 
from datetime import datetime


@dag(
        dag_id="first_dag",
        start_date=datetime(2026, 9, 20), #scheduling time line start
        #schedule="@daily",
        schedule="0 8 * * *",
        catchup=True #process applicable missed historical schedule intervals.
)
def first_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")
    
    @task.python
    def third_task():
        print("This is the third task. DAG complete!")
    
    
    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    
    first >> second >> third

# Instantiating the DAG
first_dag()