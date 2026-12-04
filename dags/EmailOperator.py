from airflow.sdk import dag,task
from datetime import datetime
from airflow.providers.smtp.operators.smtp import EmailOperator


@dag(
    dag_id = "Email_Operator"
)
def Email_Operator_dag():
    send_email_task = EmailOperator(
    task_id = "send_email_task",
    to="srijasinha2124@gmail.com",
    subject="Hi",
    conn_id="smtp_gmail",
    html_content = """
        <h3>Hello!</h3>
        <p>This email was sent from Airflow using EmailOperator.</p>
     """
    )
    send_email_task

Email_Operator_dag()