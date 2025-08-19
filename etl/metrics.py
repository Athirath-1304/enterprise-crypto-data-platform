"""
Metrics collection for ETL pipeline observability.
Tracks execution statistics and writes to partitioned Parquet files.
"""

import os
import time
from datetime import datetime, date
from pathlib import Path
from typing import Dict, Any, Optional, List
import pandas as pd
import duckdb
from .config import SETTINGS
from .utils import get_logger

logger = get_logger("metrics")

class MetricsCollector:
    """Collects and stores ETL pipeline execution metrics."""
    
    def __init__(self, metrics_base: Optional[str] = None):
        """
        Initialize metrics collector.
        
        Args:
            metrics_base: Base path for metrics storage. If None, uses OUT_BASE from config.
        """
        self.metrics_base = metrics_base or SETTINGS.out_base
        self.is_s3 = self.metrics_base.startswith("s3://")
        self.metrics_key = "metrics"
        
    def collect_run_metrics(self, 
                          dag_run_id: str,
                          task_id: str,
                          start_time: datetime,
                          end_time: datetime,
                          input_rows: int,
                          output_rows: int,
                          validation_errors: List[str],
                          watermark_before: Optional[datetime],
                          watermark_after: Optional[datetime],
                          **kwargs) -> Dict[str, Any]:
        """
        Collect metrics for a pipeline run.
        
        Args:
            dag_run_id: Airflow DAG run ID
            task_id: Airflow task ID
            start_time: Pipeline start time
            end_time: Pipeline end time
            input_rows: Number of input rows processed
            output_rows: Number of output rows written
            validation_errors: List of validation error messages
            watermark_before: Watermark before processing
            watermark_after: Watermark after processing
            **kwargs: Additional metrics to include
            
        Returns:
            dict: Collected metrics
        """
        execution_time_seconds = (end_time - start_time).total_seconds()
        
        metrics = {
            'dag_run_id': dag_run_id,
            'task_id': task_id,
            'run_date': start_time.date().isoformat(),
            'start_time': start_time.isoformat(),
            'end_time': end_time.isoformat(),
            'execution_time_seconds': execution_time_seconds,
            'input_rows': input_rows,
            'output_rows': output_rows,
            'validation_error_count': len(validation_errors),
            'validation_errors': '; '.join(validation_errors) if validation_errors else None,
            'watermark_before': watermark_before.isoformat() if watermark_before else None,
            'watermark_after': watermark_after.isoformat() if watermark_after else None,
            'success': len(validation_errors) == 0,
            'created_at': datetime.utcnow().isoformat()
        }
        
        # Add any additional metrics
        metrics.update(kwargs)
        
        return metrics
    
    def write_metrics(self, metrics: Dict[str, Any]) -> str:
        """
        Write metrics to partitioned Parquet file.
        
        Args:
            metrics: Metrics dictionary to write
            
        Returns:
            str: Path to written metrics file
        """
        if not metrics:
            logger.warning("No metrics to write")
            return ""
        
        # Create DataFrame from metrics
        df = pd.DataFrame([metrics])
        
        # Determine output path
        run_date = metrics.get('run_date', datetime.utcnow().date().isoformat())
        
        if self.is_s3:
            out_dir = f"{self.metrics_base.rstrip('/')}/{self.metrics_key}/date={run_date}"
            out_path = f"{out_dir}/metrics-{metrics.get('dag_run_id', 'unknown')}.parquet"
        else:
            out_dir = Path(self.metrics_base) / self.metrics_key / f"date={run_date}"
            out_dir.mkdir(parents=True, exist_ok=True)
            out_path = str(out_dir / f"metrics-{metrics.get('dag_run_id', 'unknown')}.parquet")
        
        # Write using DuckDB for consistency with main pipeline
        con = duckdb.connect()
        
        if self.is_s3:
            con.execute("INSTALL httpfs; LOAD httpfs;")
            self._configure_s3_credentials(con)
        
        con.register("metrics_df", df)
        con.execute(f"COPY metrics_df TO '{out_path}' (FORMAT PARQUET);")
        con.unregister("metrics_df")
        con.close()
        
        logger.info("Metrics written: %s", out_path)
        return out_path
    
    def _configure_s3_credentials(self, con: duckdb.DuckDBPyConnection):
        """Configure S3 credentials for DuckDB connection."""
        import configparser
        
        region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
        ak = os.getenv("AWS_ACCESS_KEY_ID")
        sk = os.getenv("AWS_SECRET_ACCESS_KEY")
        st = os.getenv("AWS_SESSION_TOKEN")
        
        # Try to get credentials from AWS credentials file
        if not ak or not sk:
            try:
                config = configparser.ConfigParser()
                config.read('/home/airflow/.aws/credentials')
                if 'default' in config:
                    ak = ak or config['default'].get('aws_access_key_id')
                    sk = sk or config['default'].get('aws_secret_access_key')
            except Exception:
                pass
        
        if region:
            con.execute(f"SET s3_region='{region}';")
        if ak and sk:
            con.execute(f"SET s3_access_key_id='{ak}';")
            con.execute(f"SET s3_secret_access_key='{sk}';")
        if st:
            con.execute(f"SET s3_session_token='{st}';")

# Global metrics collector instance
metrics_collector = MetricsCollector()

def get_metrics_collector() -> MetricsCollector:
    """Get the global metrics collector instance."""
    return metrics_collector
