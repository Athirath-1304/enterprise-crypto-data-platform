from datetime import datetime, date
from typing import Optional, List
from .extract import fetch_markets
from .transform import transform
from .load import write_partitioned_parquet, upsert_parquet
from .utils import get_logger
from .alerts import get_alert_manager
from .state import get_watermark_manager
from .metrics import get_metrics_collector

logger = get_logger("main")

def run(ingestion_date: Optional[str] = None, dag_run_id: str = "manual", task_id: str = "run_crypto_etl"):
    """
    Run the complete ETL pipeline with incremental ingestion, error handling, and metrics.
    
    Args:
        ingestion_date: Date for processing (YYYY-MM-DD format). If None, uses current date.
        dag_run_id: Airflow DAG run ID for metrics
        task_id: Airflow task ID for metrics
    """
    alert_manager = get_alert_manager()
    watermark_manager = get_watermark_manager()
    metrics_collector = get_metrics_collector()
    
    start_time = datetime.utcnow()
    validation_errors = []
    
    try:
        logger.info("Job start: crypto_prices_pipeline (date: %s)", ingestion_date or "current")
        
        # Read watermark for incremental processing
        watermark_before = watermark_manager.read_watermark()
        logger.info("Watermark before processing: %s", watermark_before)
        
        # Extract data
        raw = fetch_markets()
        input_rows = len(raw)
        
        # Transform data
        df = transform(raw)
        output_rows = len(df)
        
        # Load data with upsert
        if ingestion_date:
            path = upsert_parquet(df, ingestion_date)
        else:
            path = write_partitioned_parquet(df)
        
        # Update watermark
        watermark_after = datetime.utcnow()
        watermark_manager.write_watermark(watermark_after)
        
        end_time = datetime.utcnow()
        
        # Collect and write metrics
        metrics = metrics_collector.collect_run_metrics(
            dag_run_id=dag_run_id,
            task_id=task_id,
            start_time=start_time,
            end_time=end_time,
            input_rows=input_rows,
            output_rows=output_rows,
            validation_errors=validation_errors,
            watermark_before=watermark_before,
            watermark_after=watermark_after,
            ingestion_date=ingestion_date
        )
        metrics_path = metrics_collector.write_metrics(metrics)
        
        logger.info("Job done: rows=%s output=%s metrics=%s", output_rows, path, metrics_path)
        
    except ValueError as e:
        # Data quality validation failure
        error_msg = str(e)
        validation_errors.append(error_msg)
        logger.error("Data quality validation failed: %s", error_msg)
        
        # Collect failure metrics
        end_time = datetime.utcnow()
        metrics = metrics_collector.collect_run_metrics(
            dag_run_id=dag_run_id,
            task_id=task_id,
            start_time=start_time,
            end_time=end_time,
            input_rows=input_rows if 'input_rows' in locals() else 0,
            output_rows=0,
            validation_errors=validation_errors,
            watermark_before=watermark_before if 'watermark_before' in locals() else None,
            watermark_after=None,
            ingestion_date=ingestion_date
        )
        metrics_collector.write_metrics(metrics)
        
        alert_manager.alert_data_quality_failure(error_msg, dag_run_id, task_id)
        raise  # Re-raise to trigger Airflow retry
        
    except Exception as e:
        # General pipeline failure
        error_msg = str(e)
        logger.error("Pipeline failed: %s", error_msg)
        
        # Collect failure metrics
        end_time = datetime.utcnow()
        metrics = metrics_collector.collect_run_metrics(
            dag_run_id=dag_run_id,
            task_id=task_id,
            start_time=start_time,
            end_time=end_time,
            input_rows=input_rows if 'input_rows' in locals() else 0,
            output_rows=0,
            validation_errors=validation_errors,
            watermark_before=watermark_before if 'watermark_before' in locals() else None,
            watermark_after=None,
            ingestion_date=ingestion_date
        )
        metrics_collector.write_metrics(metrics)
        
        alert_manager.alert_pipeline_failure(error_msg, dag_run_id, task_id)
        raise  # Re-raise to trigger Airflow retry

if __name__ == "__main__":
    run()
