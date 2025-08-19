import os
from pathlib import Path
import pandas as pd
import duckdb
from datetime import datetime
from .config import SETTINGS
from .utils import get_logger

logger = get_logger("load")

def write_partitioned_parquet(df: pd.DataFrame) -> str:
    if df.empty:
        logger.warning("Load: no data to write")
        return ""

    ingestion_date = pd.Timestamp.utcnow().date().isoformat()

    # handle local vs s3 paths based on out_base
    out_base = SETTINGS.out_base.rstrip("/")
    is_s3 = out_base.startswith("s3://")

    if is_s3:
        out_dir = f"{out_base}/ingestion_date={ingestion_date}"
        out_path = f"{out_dir}/part-0000.parquet"
    else:
        out_dir = Path(out_base) / f"ingestion_date={ingestion_date}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = (out_dir / "part-0000.parquet").as_posix()

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")

    # Configure S3 for DuckDB
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    
    # Try to get credentials from environment variables first
    ak = os.getenv("AWS_ACCESS_KEY_ID")
    sk = os.getenv("AWS_SECRET_ACCESS_KEY")
    st = os.getenv("AWS_SESSION_TOKEN")
    
    # If not in env vars, try to read from AWS credentials file
    if not ak or not sk:
        try:
            import configparser
            config = configparser.ConfigParser()
            config.read('/home/airflow/.aws/credentials')
            if 'default' in config:
                ak = ak or config['default'].get('aws_access_key_id')
                sk = sk or config['default'].get('aws_secret_access_key')
        except Exception as e:
            logger.warning("Could not read AWS credentials file: %s", str(e))
    
    if region:
        con.execute(f"SET s3_region='{region}';")
    if ak and sk:
        con.execute(f"SET s3_access_key_id='{ak}';")
        con.execute(f"SET s3_secret_access_key='{sk}';")
        logger.info("S3 credentials configured for region: %s", region)
    else:
        logger.error("AWS credentials not found in environment or credentials file")
        raise ValueError("AWS credentials not available for S3 access")
    if st:
        con.execute(f"SET s3_session_token='{st}';")

    con.register("df_view", df)
    con.execute(f"COPY df_view TO '{out_path}' (FORMAT PARQUET);")
    con.unregister("df_view")
    con.close()

    logger.info("Load: wrote %d rows to %s", len(df), out_path)
    return out_path

def upsert_parquet(df: pd.DataFrame, ingestion_date: str = None) -> str:
    """
    Perform idempotent upsert to Parquet with deduplication by (symbol, timestamp).
    
    Args:
        df: DataFrame to upsert
        ingestion_date: Date for partitioning (YYYY-MM-DD format)
        
    Returns:
        str: Path to written Parquet file
    """
    if df.empty:
        logger.warning("Load: no data to upsert")
        return ""
    
    if ingestion_date is None:
        ingestion_date = datetime.utcnow().date().isoformat()
    
    # handle local vs s3 paths based on out_base
    out_base = SETTINGS.out_base.rstrip("/")
    is_s3 = out_base.startswith("s3://")
    
    if is_s3:
        out_dir = f"{out_base}/ingestion_date={ingestion_date}"
        out_path = f"{out_dir}/part-0000.parquet"
        existing_data_path = f"{out_dir}/*.parquet"
    else:
        out_dir = Path(out_base) / f"ingestion_date={ingestion_date}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = (out_dir / "part-0000.parquet").as_posix()
        existing_data_path = str(out_dir / "*.parquet")
    
    con = duckdb.connect()
    
    if is_s3:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        _configure_s3_credentials(con)
    
    try:
        # Register new data
        con.register("new_data", df)
        
        # Check if existing data exists
        existing_files_query = f"SELECT COUNT(*) FROM glob('{existing_data_path}')"
        existing_count = con.execute(existing_files_query).fetchone()[0]
        
        if existing_count > 0:
            # Read existing data
            con.execute(f"CREATE TABLE existing_data AS SELECT * FROM read_parquet('{existing_data_path}')")
            
            # Perform upsert with deduplication
            # Strategy: UNION ALL then deduplicate by (symbol, timestamp) keeping the latest
            upsert_query = """
            CREATE TABLE upserted_data AS
            SELECT 
                symbol,
                price,
                volume_24h,
                market_cap,
                price_change_24h,
                last_updated
            FROM (
                SELECT 
                    symbol,
                    price,
                    volume_24h,
                    market_cap,
                    price_change_24h,
                    last_updated,
                    ROW_NUMBER() OVER (
                        PARTITION BY symbol, CAST(last_updated AS DATE) 
                        ORDER BY last_updated DESC
                    ) as rn
                FROM (
                    SELECT symbol, price, volume_24h, market_cap, price_change_24h, last_updated FROM existing_data
                    UNION ALL
                    SELECT symbol, price, volume_24h, market_cap, price_change_24h, last_updated FROM new_data
                ) combined
            ) ranked
            WHERE rn = 1
            ORDER BY symbol, last_updated
            """
            
            con.execute(upsert_query)
            
            # Write deduplicated data
            con.execute(f"COPY upserted_data TO '{out_path}' (FORMAT PARQUET);")
            
            # Get row counts for logging
            new_count = con.execute("SELECT COUNT(*) FROM new_data").fetchone()[0]
            existing_count = con.execute("SELECT COUNT(*) FROM existing_data").fetchone()[0]
            final_count = con.execute("SELECT COUNT(*) FROM upserted_data").fetchone()[0]
            
            logger.info("Load: upserted %d new + %d existing = %d final rows to %s", 
                       new_count, existing_count, final_count, out_path)
            
            # Clean up temporary tables
            con.execute("DROP TABLE existing_data")
            con.execute("DROP TABLE upserted_data")
            
        else:
            # No existing data, just write new data
            con.execute(f"COPY new_data TO '{out_path}' (FORMAT PARQUET);")
            logger.info("Load: wrote %d new rows to %s", len(df), out_path)
        
        # Clean up
        con.unregister("new_data")
        
    except Exception as e:
        logger.error("Load: upsert failed: %s", str(e))
        raise
    finally:
        con.close()
    
    return out_path

def _configure_s3_credentials(con: duckdb.DuckDBPyConnection):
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
