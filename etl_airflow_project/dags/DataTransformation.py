
from airflow.sdk import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime
from decimal import Decimal


@dag(
    dag_id="TransformData"
)

def Transformation():
    @task
    def DataTransformation():

        hook = MySqlHook(mysql_conn_id="mysql_sales")

        # Read all table names
        tables = hook.get_records("SHOW TABLES")

        for table in tables:

            table_name = table[0]

            # Skip staging tables
            if table_name.startswith("stg_"):
                continue

            print("Processing table:", table_name)

            # Read records from the current table
            records = hook.get_records(
                f"SELECT * FROM `{table_name}`"
            )

            # Transform string values
            transformed_rows = []

            for row in records:
                row = list(row)

                for i in range(len(row)):
                    if isinstance(row[i], str):
                        row[i] = row[i].strip().title()

                transformed_rows.append(tuple(row))

            print("Records read:", len(records))

            # Orders transformation
            if table_name == "orders":

                for row in records:
                    quantity = row[3]
                    amount = Decimal(str(row[6]))
                    order_date = row[4]
                    updated_date = row[5]

                    total = quantity * amount
                    days_to_update = (updated_date - order_date).days

                    print(
                        "Total amount:", total,
                        "Days to update:", days_to_update
                    )

            # Products transformation
            elif table_name == "products":

                for row in records:
                    product_id = row[0]
                    amount = Decimal(str(row[6]))

                    discount = amount * Decimal("0.10")
                    discounted_price = amount - discount

                    tax = discounted_price * Decimal("0.18")
                    final_price = discounted_price + tax

                    hook.run(
                        """
                        UPDATE products
                        SET final_price = %s
                        WHERE product_id = %s
                        """,
                        parameters=(
                            str(final_price),
                            product_id
                        )
                    )

            # Customer transformation
            elif table_name == "customer":

                for row in records:
                    customer_id = row[0]
                    name = row[1].strip().title()

                    customer_score = customer_id * 100
                    name_length = len(name)

                    hook.run(
                        """
                        UPDATE customer
                        SET name = %s,
                            customer_score = %s,
                            name_length = %s
                        WHERE customer_id = %s
                        """,
                        parameters=(
                            name,
                            customer_score,
                            name_length,
                            customer_id
                        )
                    )

        print("Data transformation completed!")


    DataTransformation()


Transformation()