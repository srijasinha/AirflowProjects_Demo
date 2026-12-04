from airflow.sdk import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime,date
from decimal import Decimal


@dag(
    dag_id="CleaningData"
)
def DataCleaning():

    @task
    def DataClean():

        hook = MySqlHook(mysql_conn_id="mysql_sales")

        # Read tables
        tables = hook.get_records("SHOW TABLES")

        for table in tables:
            table_name = table[0]

            if not table_name.startswith("stg_"):
                continue
            records = hook.get_records(f"SELECT * FROM {table_name}")

            # Validate columns
            columns = hook.get_records(f"SHOW COLUMNS FROM {table_name}")

            validate_column = []
            for column in columns:
                validate_column.append(column[0])

            print("Columns:", validate_column)

            # Remove spaces and missing values and put in bad records
            
            remove_extra_space = []
            bad_records = []

            for row in records:
                row = list(row)
                bad_value = False

                for i in range(len(row)):
                    if isinstance(row[i], str):
                        row[i] = row[i].strip()

                    if row[i] is None or row[i] == "":
                        print(f"Bad column: {validate_column[i]}, Value: {row[i]}")
                        bad_value = True

                if bad_value:
                    bad_records.append(row)
                else:
                    remove_extra_space.append(row)

            # Remove duplicates
            unique_rows = []

            for row in remove_extra_space:
                if row not in unique_rows:
                    unique_rows.append(row)

            # Validate data types
            valid_rows = []
            

            for row in unique_rows:
                valid = True

                for i in range(len(columns)):
                    sql_type = columns[i][1].lower()
                    value = row[i]

                    if sql_type.startswith(("int", "bigint", "smallint", "tinyint")):
                        if not isinstance(value, int):
                            valid = False

                    elif sql_type.startswith(("varchar", "char", "text")):
                        if not isinstance(value, str):
                            valid = False
                    elif sql_type.startswith(("date","timestamp","datetime")):
                        if not isinstance(value, (date, datetime)):
                            valid = False

                    elif sql_type.startswith(("decimal", "numeric")):
                        if not isinstance(value, (int, float, Decimal)):
                            valid = False

                if valid:
                    valid_rows.append(row)
                else:
                    bad_records.append(row)
                    print(f"Rejected invalid data type from {table_name}", row)

            #Validate formats of date

            for i in range(len(columns)):
                if columns[i][0].lower().endswith("date"):
                    for row in valid_rows:
                        if isinstance(row[i], (date, datetime)):
                            print(f"Valid dates from {table_name}")
                        else:
                            print(f"Invalid date from {table_name}:", row[i])
            # Validate business rules
            business_valid_rows = []

            for row in valid_rows:
                if row[0] > 0:
                    business_valid_rows.append(row)
                else:
                    bad_records.append(row)
                    print("Rejected business rule:", row)
                    
            # Create target table name
            target_table = table_name.removeprefix("stg_")

            # Get target column names
            target_fields = validate_column

            existing_rows = hook.get_records(
                f"SELECT * FROM {target_table}"
            )

            # Store existing rows in a set
            unique_rows = set()

            for row in existing_rows:
                unique_rows.add(tuple(row))
            existing_rows = unique_rows

            # Collect only new rows
            new_rows = []

            for row in business_valid_rows:
                row = tuple(row)

                if row not in existing_rows:
                    new_rows.append(row)
                    existing_rows.add(row)
                else:
                    print("Duplicate row skipped:", row)

            # Insert new rows into target table
            if new_rows:
                hook.insert_rows(
                    table=target_table,
                    rows=new_rows,
                    target_fields=target_fields
                )
                print("New rows inserted:", len(new_rows))
            else:
                print("No new rows to insert")

            print(f"Processed {table_name} -> {target_table}")
            print("Bad records:", bad_records)
    DataClean()

DataCleaning()