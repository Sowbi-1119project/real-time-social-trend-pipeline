from datetime import datetime, timedelta
import sqlite3
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

DB_PATH = "/home/Sowbarneka/social_trend_project/trends.db"
REPORT_PATH = "/home/Sowbarneka/social_trend_project/trend_summary_report.txt"

def check_data_quality():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM posts WHERE text IS NULL OR text = ''")
    bad_records = cursor.fetchone()[0]
    conn.close()

    if bad_records > 0:
        raise ValueError(f"Data Quality Failed: {bad_records} empty posts found!")
    print("Data Quality Check Passed: 0 empty posts.")

def generate_trend_summary():
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql_query("SELECT * FROM hashtags ORDER BY count DESC LIMIT 5", conn)
    conn.close()

    with open(REPORT_PATH, "a") as f:
        f.write(f"\n--- Trend Report at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ---\n")
        f.write(df.to_string(index=False))
        f.write("\n-----------------------------------------\n")
    print("Trend summary report updated!")

default_args = {
    'owner': 'sowbarneka',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='social_media_trend_automation',
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule='*/5 * * * *',
    catchup=False
) as dag:

    dq_task = PythonOperator(
        task_id='data_quality_check',
        python_callable=check_data_quality
    )

    summary_task = PythonOperator(
        task_id='generate_trend_summary',
        python_callable=generate_trend_summary
    )

    dq_task >> summary_task
