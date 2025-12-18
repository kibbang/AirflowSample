from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from airflow.operators.bash import BashOperator

def print_logical_date():
    context = get_current_context()
    logical_date = context['logical_date']
    print(f"logical date: {logical_date}")

def fail_once(**kwargs):
    ti = kwargs['ti']

    if ti.try_number == 1:
        raise ValueError("First Failure")
    print("Retry succeeded!")

def hello_airflow(**kwargs):
    print("Hello Airflow!")

# 여기서부터
with DAG(
    dag_id="first_dag",
    start_date=datetime(2025, 12, 18),
    schedule_interval="* * * * *",
    tags=["first_dag"],
    catchup=False,
) as dag: # 여기까지가 DAG 정의
    # 여기서 부터는 Operator 정의 분석
    print_date = PythonOperator(
        task_id="print_date",
        python_callable=print_logical_date,
    )

    fail_once_task = PythonOperator(
        task_id="fail_once_task",
        python_callable=fail_once,
        retries=1,
        retry_delay=timedelta(seconds=10),
        provide_context=True,
    )

    hello_task = PythonOperator(
        task_id="hello_task",
        python_callable=hello_airflow,
    )

    write_file = BashOperator(
        task_id="write_file",
        bash_command='''
        echo "logical date: {{ logical_date }}" >> /tmp/airflow_test.txt
        ''',
    )

    print_date >> write_file >> hello_task
