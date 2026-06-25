"""
DataOps pipeline DAG.

Deployed automatically by the git-sync container (CI): when a change is merged
into the GitHub `main` branch, git-sync pulls it into the shared volume within
~15s and Airflow picks up the new version -- no manual copy to the containers.

The cleaning runs INSIDE the spark_client container (NOT on Airflow) through an
SSHOperator that calls spark-submit. The PySpark app is read from the SAME
git-synced volume mounted into spark_client (no manual copy there either).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# PySpark app path inside spark_client (delivered by git-sync into /opt/dataops-repo).
SPARK_APP = "/opt/dataops-repo/current/dataops_demo/clean_store_transactions.py"

# spark-submit with the jars needed to read RustFS (s3a) and write PostgreSQL (jdbc).
SUBMIT_CMD = (
    "/opt/spark/bin/spark-submit "
    "--packages org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.3 "
    f"{SPARK_APP}"
)

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="dataops_clean_dag",
    description="Clean dirty_store_transactions on spark_client and load into traindb",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["de14", "dataops", "homework"],
) as dag:

    # Run the PySpark cleaning app on spark_client via SSH.
    clean_on_spark = SSHOperator(
        task_id="clean_on_spark_client",
        ssh_conn_id="spark_ssh_conn",
        command=SUBMIT_CMD,
        conn_timeout=300,
        cmd_timeout=900,
        get_pty=True,
    )

    # Verification: count rows in the freshly loaded table (proof in logs / XCom).
    verify_load = SQLExecuteQueryOperator(
        task_id="verify_row_count",
        conn_id="traindb_conn",
        sql="SELECT count(*) AS row_count FROM public.clean_data_transactions;",
        return_last=True,
    )

    clean_on_spark >> verify_load
