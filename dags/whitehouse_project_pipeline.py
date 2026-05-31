from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from datetime import datetime

# ---------------- DAG CONFIG ----------------
with DAG(
    dag_id="whitehouse_project_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,   # manual trigger
    catchup=False
) as dag:

    # ---------------- TASK 1: Check HDFS Input ----------------
    check_hdfs = BashOperator(
        task_id="check_hdfs_data",
        bash_command="hdfs dfs -ls /whitehouse_visits.txt"
    )

    # ---------------- TASK 2: Run Spark Job ----------------
    run_spark = BashOperator(
        task_id="run_spark_etl",
        bash_command="spark-submit /home/talentum/Desktop/airflow-tutorial/scripts/spark_job.py"
    )

    # ---------------- TASK 3: Validate Output ----------------
    validate_output = BashOperator(
        task_id="validate_orc_output",
        bash_command="hdfs dfs -ls /whitehouse/wh_visits_orc"
    )

    # ---------------- PIPELINE FLOW ----------------
    check_hdfs >> run_spark >> validate_output
