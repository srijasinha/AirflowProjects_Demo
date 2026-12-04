from airflow.sdk import dag,task,TaskGroup
from airflow.providers.standard.operators.python import PythonOperator


@dag(
    dag_id = "TaskGroupDemo"
)
def task_group_dag():

    @task
    def extract_customer_data():
        print("Extracting customer data")

    @task
    def extract_sales_data():
        print("Extracting sales data")

    @task
    def transform_customer_data(data_cus):
        data_cus = [132,432,5423,32]
        print("Transform customer data", data_cus)
        return data_cus 

    @task
    def transform_sales_data(data):
        data = [1,2,3]
        print("Transform sales data",data) 
        return data

    @task
    def load_data():
        print("load all data")


    with TaskGroup("extract_group"):
        extract_customer = extract_customer_data()
        extract_sales = extract_sales_data()
        

    with TaskGroup("transform_group"):
        transform_customer = transform_customer_data(extract_customer)    
        transform_sales = transform_sales_data(extract_sales)

    extract_customer >> extract_sales
    transform_customer >> transform_sales
    [transform_customer,transform_sales] >> load_data()
 
task_group_dag()