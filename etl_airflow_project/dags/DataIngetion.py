from airflow.sdk import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime
from airflow.exceptions import AirflowException
import os
import csv
import shutil
@dag(
    dag_id="FileIngestion",
    schedule=None,
    catchup=False
)
def customer_file_ingestion():
    @task
    #Discover files
    def discover_files():
        folder = "/opt/airflow/etl_airflow_project/data/"
        files = []
        for file_name in os.listdir(folder):
            if file_name.endswith(".csv"):
                file_path = os.path.join(folder, file_name)
                if os.path.isfile(file_path):
                    print(f"File found: {file_name}")
                    files.append(file_path)
        if not files:
            raise FileNotFoundError("No CSV files found")
        
        return files
    
    @task
    #Validate file 
    def file_validate(file_path):
        print(f"validating:{file_path}")

        #check extension
        if not file_path.lower().endswith(".csv"):
            raise AirflowException(
                f"Invalid file extension: {file_path}")
        print("✓ Extension check passed")

    @task
    def process_file(file_path):
        file_name = os.path.basename(file_path)
        print(f"Processing: {file_name}")
        try:
            with open(file_path, "r") as file:
                csv_reader = csv.DictReader(file)
                actual_columns = csv_reader.fieldnames
                if not actual_columns:
                    raise ValueError("Header is missing")

                # Stg_customer
                stg_customer = [
                    "customer_id",
                    "name" ,
                    "city" ,
                    "load_date"
                ]

                # stg_product columns
                stg_products = [
                                    "order_id" ,
                                    "customer_id" ,
                                    "product_id" ,
                                    "quantity" ,
                                    "order_date" ,
                                    "updated_date" ,
                                    "amount" ,
                                    "load_date" 
                ]

                #stg_order 
                stg_orders = [
                                    "order_id" ,
                                    "customer_id" ,
                                    "product_id" ,
                                    "quantity" ,
                                    "order_date" ,
                                    "updated_date" ,
                                    "amount" ,
                                    "load_date" 
                ]


                if all(col in actual_columns for col in stg_customer):
                    table_name = "stg_customer"
                    required_columns = stg_customer

                elif all(col in actual_columns for col in stg_products):
                    table_name = "stg_products"
                    required_columns = stg_products

                elif all(col in actual_columns for col in stg_orders):
                    table_name = "stg_orders"
                    required_columns = stg_orders

                else:
                    raise ValueError(
                        f"Unknown file type or missing columns: {actual_columns}"
                    )

                # Read rows
                rows = []

                for row in csv_reader:
                    rows.append(tuple(row[col] for col in required_columns))

            if not rows:
                raise ValueError("File has no data")

            print(f"File is valid: {file_name}")

            # Insert into the correct staging table
            mysql_hook = MySqlHook(mysql_conn_id="mysql_sales")

            mysql_hook.insert_rows(
                table=table_name,
                rows=rows,
                target_fields=required_columns
            )

            print(f"{len(rows)} rows inserted into {table_name}")


        except Exception as e:
            print(f"File failed: {file_name}")
            print(f"Reason: {e}")

            quarantine_folder = "/opt/airflow/etl_airflow_project/data/quarantine"
            os.makedirs(quarantine_folder, exist_ok=True)

            file_name = os.path.basename(file_path)
            quarantine_path = os.path.join(
                            quarantine_folder,
                            file_name
                        )
            shutil.move(file_path, quarantine_path)
            print(f"Invalid file moved to quarantine: {file_name}")
            raise

    files = discover_files()
    process_file.expand(file_path=files)
    
customer_file_ingestion()