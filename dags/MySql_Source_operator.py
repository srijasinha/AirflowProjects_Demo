from airflow.sdk import dag, task 
from datetime import datetime
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag(
    dag_id = "mySqlOperator_demo",
)
def MySQL_operator_demo():
    create_table = SQLExecuteQueryOperator(
        task_id = "Create_Table",
        conn_id = "my_sql_conn",
        sql = """
        CREATE TABLE IF NOT EXISTS Employee(
            Id INT AUTO_INCREMENT PRIMARY KEY,
            Name varchar(50) NOT NULL,
            City varchar(50),
            Gender char(1)
        );
    """
    )

    insert_data = SQLExecuteQueryOperator(
        task_id='Insert_Data',
        conn_id='my_sql_conn',
        sql="""
        TRUNCATE TABLE Employee;
        INSERT INTO Employee (ID,Name, City, Gender)
        VALUES (1,'Alice', 'Patna', 'F'),
               (2,'Ram', 'Pune', 'M'),
               (3,'Srija', 'Mumbai', 'F'),
               (4,'Puja', 'Haryana', 'F'),
               (5,'Aman', 'Banglore', 'M');
        """
    )

    
    read_data = SQLExecuteQueryOperator(
        task_id='Read_Data',
        conn_id='my_sql_conn',
        sql="""
        SELECT * FROM Employee;
        """
    )

    # Update Data (U)
    update_data = SQLExecuteQueryOperator(
        task_id='Update_Data',
        conn_id='my_sql_conn',
        sql="""
        UPDATE Employee
        SET Name = 'Anil'
        WHERE Id = 5;
        """
    )

    # delete Data (U)
    delete_data = SQLExecuteQueryOperator(
            task_id='Delete_Data',
            conn_id='my_sql_conn',
            sql="""
            delete from Employee WHERE Id = 3;
            """
        )
    
    create_table >> insert_data >>read_data >> update_data >>delete_data

MySQL_operator_demo()