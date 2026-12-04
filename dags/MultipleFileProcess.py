from airflow.sdk import dag,task

@dag  (
   dag_id = "ProcessMultipleFiles"
)

def Process_multiple_files_dag():

    @task
    def process_files(files):
        print("process files",files)
    file_list = ["a.csv","b.csv","c.csv","d.csv"]
    process_files.expand(files = file_list)

    process_files        

Process_multiple_files_dag()
