from airflow.sdk import dag
from airflow.providers.common.sql.operators.sql  import SQLExecuteQueryOperator

@dag (
    "CreateTableETLProject"
)
#create staging table

def Create_table_dag(): 

    customer_table = SQLExecuteQueryOperator(
        task_id = "stg_customer",
        conn_id = "mysql_sales",
        sql = """
            CREATE TABLE IF NOT EXISTS stg_customer(
              customer_id INT,
              name VARCHAR(100),
              city VARCHAR(100),
              Name_Length INT,
              load_date DATE
            );
        """
    )

    orders_table = SQLExecuteQueryOperator(
        task_id = "stg_order",
        conn_id = "mysql_sales",
        sql = """
            CREATE TABLE IF NOT EXISTS stg_orders(
                order_id INT,
                customer_id INT,
                product_id INT,
                quantity INT,
                order_date DATE,
                updated_date DATE,
                amount DECIMAL(12,2),
                load_date DATETIME
            );
        """
    )

    product_table = SQLExecuteQueryOperator(
        task_id = "stg_products",
        conn_id = "mysql_sales",
        sql = """
            CREATE TABLE IF NOT EXISTS stg_products(
                order_id INT,
                customer_id INT,
                product_id INT,
                quantity INT,
                order_date DATE,
                updated_date DATE,
                amount DECIMAL(12,2),
                load_date DATETIME
            );
       """
    )

    dim_customer_table = SQLExecuteQueryOperator(
        task_id = "customer",
        conn_id = "mysql_sales",
        sql = """
            CREATE TABLE IF NOT EXISTS customer (
            customer_id INT,
            name VARCHAR(100),
            city VARCHAR(100),
            Name_Length INT,
            load_date DATE
        );
        """
    )

    dim_product_table = SQLExecuteQueryOperator(
            task_id = "product",
            conn_id = "mysql_sales",
            sql = """
            CREATE TABLE IF NOT EXISTS products(
                product_key INT AUTO_INCREMENT PRIMARY KEY,
                order_id INT,
                customer_id INT,
                product_id INT,
                product_name VARCHAR(100),
                final_price DECIMAL(12,2),
                created_date DATETIME
            );
            """
    )

    dim_fact_sales = SQLExecuteQueryOperator(
            task_id = "orders",
            conn_id = "mysql_sales",
            sql = """ CREATE TABLE IF NOT EXISTS orders(
                order_id INT,
                customer_id INT,
                product_id INT,
                quantity INT,
                order_date DATE,
                updated_date DATE,
                amount DECIMAL(12,2),
                load_date DATETIME
        );
        """
    )
    customer_table>>orders_table>>product_table>>dim_customer_table>>dim_product_table>>dim_fact_sales

Create_table_dag()