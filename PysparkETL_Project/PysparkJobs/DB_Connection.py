from mysql.connector.pooling import MySQLConnectionPool

connection_pool = MySQLConnectionPool(
    pool_name="retail_pool",
    pool_size=5,
    host="mysql_source",
    port=3306,
    user="root",
    password="srija",
    database="retail_db"
)

def get_connection():
    return connection_pool.get_connection()