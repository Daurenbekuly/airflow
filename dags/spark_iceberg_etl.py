"""
Spark Iceberg ETL Pipeline

Orchestrates Spark Scala jobs from the scala-sbt project
(com.example.scala.*) to run an Iceberg-based ETL workflow.

The JAR is expected at /opt/airflow/jars/scala-sbt_2.12-1.0.0-SNAPSHOT.jar
(mounted from ./jars on the host).

Spark jobs are submitted to the spark-iceberg container via SparkSubmitOperator
using the spark_default connection (spark://spark-iceberg:7077).
"""

from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.task.trigger_rule import TriggerRule

JAR_PATH = "/opt/airflow/jars/scala-sbt_2.12-1.0.0-SNAPSHOT.jar"

PACKAGES = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1",
    "org.apache.iceberg:iceberg-aws-bundle:1.8.1",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])

SPARK_CONF = {
    "spark.jars.packages": PACKAGES,
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.rest": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.rest.type": "rest",
    "spark.sql.catalog.rest.uri": "http://iceberg-rest:8181",
    "spark.sql.catalog.rest.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.rest.s3.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "admin",
    "spark.hadoop.fs.s3a.secret.key": "password",
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.path.style.access": "true",
}

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def _check_jar_exists(**context):
    import os

    if os.path.isfile(JAR_PATH):
        return "ingest_to_iceberg"
    return "jar_missing"


def _log_pipeline_result(**context):
    logical_date = context.get("logical_date", "N/A")
    print(f"Pipeline completed for logical_date={logical_date}")
    print(f"Run ID: {context['run_id']}")


with DAG(
    dag_id="spark_iceberg_etl",
    default_args=default_args,
    description="Spark Scala ETL pipeline writing to Apache Iceberg via REST catalog",
    schedule=timedelta(days=1),
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["spark", "iceberg", "etl", "scala"],
) as dag:

    check_jar = BranchPythonOperator(
        task_id="check_jar_exists",
        python_callable=_check_jar_exists,
    )

    jar_missing = BashOperator(
        task_id="jar_missing",
        bash_command=(
            'echo "ERROR: JAR not found at {{ params.jar_path }}. '
            'Build it with: cd ../scala-sbt && sbt assembly" && exit 1'
        ),
        params={"jar_path": JAR_PATH},
    )

    ingest = SparkSubmitOperator(
        task_id="ingest_to_iceberg",
        application=JAR_PATH,
        java_class="com.example.scala.IcebergWrite",
        conn_id="spark_default",
        conf=SPARK_CONF,
    )

    segment = SparkSubmitOperator(
        task_id="broadcast_join_segmentation",
        application=JAR_PATH,
        java_class="com.example.scala.BroadcastJoin",
        conn_id="spark_default",
        conf=SPARK_CONF,
    )

    repartition = SparkSubmitOperator(
        task_id="repartition_output",
        application=JAR_PATH,
        java_class="com.example.scala.Repartition",
        conn_id="spark_default",
        conf=SPARK_CONF,
    )

    merge = SparkSubmitOperator(
        task_id="iceberg_merge_upsert",
        application=JAR_PATH,
        java_class="com.example.scala.IcebergWriteMerge",
        conn_id="spark_default",
        conf=SPARK_CONF,
    )

    log_result = PythonOperator(
        task_id="log_pipeline_result",
        python_callable=_log_pipeline_result,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    check_jar >> [ingest, jar_missing]
    ingest >> segment >> repartition >> merge >> log_result
    jar_missing >> log_result
