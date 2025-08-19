from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.context import Context
from airflow.utils.session import provide_session
from airflow.models import TaskInstance
import sys
import logging
import traceback
sys.path.append("/opt/airflow")

from etl.main import run as etl_run

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data_eng",
    "depends_on_past": False,
    "email": ["alerts@google.com"],
    "email_on_failure": True,
    "email_on_retry": True,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "sla": timedelta(minutes=10),
}

def run_etl_with_context(**context):
    """Wrapper function to handle Airflow context and backfill parameters."""
    dag_run = context['dag_run']
    task_instance = context['task_instance']
    
    # Get backfill parameters from DAG run configuration
    start_date = dag_run.conf.get('start_date')
    end_date = dag_run.conf.get('end_date')
    
    # Get current execution date
    execution_date = context['execution_date']
    
    # Determine ingestion date
    if start_date and end_date:
        # Backfill mode: process specific date range
        current_date = execution_date.date()
        start_dt = datetime.strptime(start_date, "%Y-%m-%d").date()
        end_dt = datetime.strptime(end_date, "%Y-%m-%d").date()
        if start_dt <= current_date <= end_dt:
            ingestion_date = current_date.isoformat()
            logger.info(f"Backfill processing date: {ingestion_date}")
        else:
            logger.info(f"Skipping date {current_date} (not in backfill range)")
            return
    else:
        # Normal mode: use execution date
        ingestion_date = execution_date.date().isoformat()
    
    # Run ETL with context
    etl_run(
        ingestion_date=ingestion_date,
        dag_run_id=dag_run.run_id,
        task_id=task_instance.task_id
    )


def on_success_callback(context):
    """Callback function for successful task completion."""
    task_instance = context['task_instance']
    dag_run = context['dag_run']
    execution_date = context['execution_date']
    
    # Log success summary
    duration = task_instance.duration
    logger.info(f"✅ Task SUCCESS: {task_instance.task_id}")
    logger.info(f"   DAG Run ID: {dag_run.run_id}")
    logger.info(f"   Execution Date: {execution_date}")
    logger.info(f"   Duration: {duration:.2f} seconds")
    
    # Log additional context if available
    if hasattr(task_instance, 'xcom_pull'):
        try:
            rows_written = task_instance.xcom_pull(key='rows_written')
            output_path = task_instance.xcom_pull(key='output_path')
            if rows_written:
                logger.info(f"   Rows Written: {rows_written}")
            if output_path:
                logger.info(f"   Output Path: {output_path}")
        except Exception as e:
            logger.debug(f"Could not retrieve XCom data: {e}")
    
    # Print success message for monitoring
    print(f"🎉 ETL Pipeline SUCCESS - {task_instance.task_id} completed in {duration:.2f}s")


def on_failure_callback(context):
    """Callback function for task failure."""
    task_instance = context['task_instance']
    dag_run = context['dag_run']
    execution_date = context['execution_date']
    exception = context.get('exception')
    
    # Log failure details
    logger.error(f"❌ Task FAILURE: {task_instance.task_id}")
    logger.error(f"   DAG Run ID: {dag_run.run_id}")
    logger.error(f"   Execution Date: {execution_date}")
    logger.error(f"   Try Number: {task_instance.try_number}")
    logger.error(f"   Max Tries: {task_instance.max_tries}")
    
    if exception:
        logger.error(f"   Exception: {exception}")
        logger.error(f"   Traceback: {traceback.format_exc()}")
    
    # Print failure message for monitoring
    print(f"💥 ETL Pipeline FAILURE - {task_instance.task_id} failed on try {task_instance.try_number}")
    if exception:
        print(f"   Error: {exception}")
    
    # TODO: In production, this would send to alerting system (Slack, email, etc.)
    # For now, just log the failure
    logger.error("🚨 ALERT: ETL Pipeline failure detected - manual intervention may be required")

with DAG(
    "crypto_prices_pipeline",
    default_args=default_args,
    description="Daily crypto ETL pipeline with backfill support",
    schedule_interval="5 9 * * *",  # every day 9:05
    start_date=datetime(2025, 8, 19),
    catchup=False,
    tags=["crypto", "etl"],
) as dag:

    run_etl = PythonOperator(
        task_id="run_crypto_etl",
        python_callable=run_etl_with_context,
        provide_context=True,
        on_success_callback=on_success_callback,
        on_failure_callback=on_failure_callback,
        sla=timedelta(minutes=5),  # SLA: must finish within 5 minutes
    )

    run_etl
