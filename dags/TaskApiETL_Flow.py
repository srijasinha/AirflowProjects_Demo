from airflow.sdk import dag, task
from airflow.providers.standard.operators.python import PythonOperator

@dag(
    dag_id = "ETL_Api_flow"
)

def etl_api_dag():

    @task
    def extract():
        data = [1,2,4,5]
        print("Data to be get extracted",data)
        return data
    
    @task
    def transform(data):
        result = []

        for i in data:
            transformed_value = i * 2
            result.append(transformed_value)
        print("Data to be transformed:", data)
        print("Transformed data:", result)

        return result
        
    @task  
    def load(data):
        print("Loading data", data)
        return data

    data = extract()
    tranformed_data = transform(data)
    load(tranformed_data)

etl_api_dag()