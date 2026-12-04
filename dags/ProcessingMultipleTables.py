from airflow.sdk import dag,task

@dag  (
   dag_id = "ProcessMultipleTables"
)

def Process_multiple_tables_dag():

    @task
    def process_tables(tables):
        print("process tables",tables)
    table_list = ["Star","Employee","DXC","Student"]
    process_tables.expand(tables = table_list)

Process_multiple_tables_dag()