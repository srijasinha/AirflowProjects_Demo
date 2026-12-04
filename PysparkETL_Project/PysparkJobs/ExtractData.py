from pyspark.sql import SparkSession
import os
import pandas as pd
from pyspark.sql.types import *
from LoadStg_Data import load_raw_data
from DB_Connection import get_connection

def main():
    spark = (
        SparkSession.builder.appName("RetailMultiSourceEtl").getOrCreate()
    )
    folder = "/opt/airflow/PysparkETL_Project/data/"
    os.makedirs(folder,exist_ok = True)

    SQL_Path = "/opt/airflow/PysparkETL_Project/data/"
    os.makedirs(SQL_Path,exist_ok = True)


    #Read customer data
    customers_df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .csv(f"{folder}/customers.csv")

    customers_df.show()

    customers_df.write.mode("overwrite").parquet(
        f"{folder}/customers"
    )
    print("Customer data read succesfully")

    # Read Inventory JSON data
    # Read Inventory JSON data
    Inventory_df = spark.read \
        .option("multiline", True) \
        .option("inferSchema", True) \
        .json(f"{folder}/inventory.json")

    Inventory_df.show(truncate=False)

    Inventory_df.printSchema()
    Inventory_df.write.mode("overwrite").parquet(
        f"{folder}/inventory"
    )
    print("Inventory data read successfully!")

    # Read Orders data from Excel
    orders_pd = pd.read_excel(f"{folder}/orders.xlsx")

    Orders_df = spark.createDataFrame(orders_pd)

    Orders_df.show()
    Orders_df.write.mode("overwrite").parquet(
        f"{folder}/orders"
    )

    print("Orders data read successfully")

    #Read payment data
    Payment_df = spark.read\
        .option("header", True) \
        .option("inferSchema", True) \
        .csv(f"{folder}/payment.csv")

    Payment_df.show()

    Payment_df.write.mode("overwrite").parquet(
        f"{folder}/payment"
    )

    print("Payment data read succesfully")

    #Read Product data from sql 
    conn = get_connection()
    cursor = conn.cursor()

    try:
        # Fetch data from SQL
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM stg_product")
        rows = cursor.fetchall()

        # Define schema
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("price", StringType(), True),
            StructField("batch_id", StringType(), True)
        ])
        products_df = spark.createDataFrame(rows, schema)

        products_df.show()

    finally:
        cursor.close()
        conn.close()

    #Read shipment data
    conn = get_connection()
    cursor = conn.cursor()

    try:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM stg_shipment")
        rows = cursor.fetchall()

        schema = StructType([
            StructField("shipment_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("shipment_status", StringType(), True),
            StructField("shipment_date", StringType(), True),
            StructField("delivery_date", StringType(), True),
            StructField("batch_id", StringType(), True)

        ])

        shipment_df = spark.createDataFrame(rows, schema)

        shipment_df.show()

    finally:
        cursor.close()
        conn.close()

    #Loading data in stg_table
    load_raw_data(customers_df, "stg_customer", "customer_id")
    load_raw_data(Inventory_df,"stg_inventory","warehouse_id")
    load_raw_data(Orders_df,"stg_orders","order_id")
    load_raw_data(Payment_df, "stg_payment", "payment_id")
    load_raw_data(products_df,"stg_product","product_id")
    load_raw_data(shipment_df,"stg_shipment","shipment_id")


if __name__ == "__main__":
    main()