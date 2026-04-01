"""
Employee Data ETL Pipeline
Extract → Transform (with validation) → Load
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../plugins'))

from helpers.extract import extract_employees
from helpers.transform import transform_employees
from helpers.load import load_employees

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='employee_etl_pipeline',
    default_args=default_args,
    description='Process employee data: extract, calculate final salary, load to MySQL',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['employee', 'salary', 'etl', 'hr'],
) as dag:

    extract_task = PythonOperator(
        task_id='extract_employees',
        python_callable=extract_employees,
    )

    transform_task = PythonOperator(
        task_id='transform_employees',
        python_callable=transform_employees,
    )

    load_task = PythonOperator(
        task_id='load_employees',
        python_callable=load_employees,
    )

    # Task dependencies
    extract_task >> transform_task >> load_task