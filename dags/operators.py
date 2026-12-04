from airflow.sdk import dag, task 
from airflow.providers.standard.operators.bash import BashOperator


@dag(
        dag_id="Bash_Operator",
)
def Bash_Operator():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")
    
    @task.python
    def third_task():
        print("This is the third task. DAG complete!")

    @task.bash
    def bash_operator_run ():
        print("This is the batch operator task. DAG complete!")
        return "echo https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html"

    bash_task_old_method =BashOperator(
        task_id = "bash_task_old_method",
        bash_command = "echo https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html"
    )

    
    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    bash_operator = bash_operator_run()
    bash_old = bash_task_old_method
    first >> second >> third >>bash_operator >> bash_old

# Instantiating the DAG
Bash_Operator()