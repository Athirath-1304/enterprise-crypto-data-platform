"""
State management for incremental ingestion with watermark persistence.
Supports both local file system and S3 state storage.
"""

import json
import os
from datetime import datetime, date
from pathlib import Path
from typing import Optional, Dict, Any
import duckdb
from .config import SETTINGS
from .utils import get_logger

logger = get_logger("state")

class WatermarkManager:
    """Manages watermark state for incremental data ingestion."""
    
    def __init__(self, state_base: Optional[str] = None):
        """
        Initialize watermark manager.
        
        Args:
            state_base: Base path for state storage. If None, uses OUT_BASE from config.
        """
        self.state_base = state_base or SETTINGS.out_base
        self.is_s3 = self.state_base.startswith("s3://")
        self.watermark_key = "_state/watermark.json"
        
    def _get_state_path(self) -> str:
        """Get the full path to the watermark state file."""
        if self.is_s3:
            return f"{self.state_base.rstrip('/')}/{self.watermark_key}"
        else:
            return str(Path(self.state_base) / self.watermark_key)
    
    def read_watermark(self) -> Optional[datetime]:
        """
        Read the current watermark from state storage.
        
        Returns:
            datetime: Last processed timestamp, or None if no watermark exists
        """
        try:
            if self.is_s3:
                return self._read_watermark_from_s3()
            else:
                return self._read_watermark_from_local()
        except Exception as e:
            logger.warning("Could not read watermark: %s", str(e))
            return None
    
    def _read_watermark_from_s3(self) -> Optional[datetime]:
        """Read watermark from S3."""
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        
        # Configure S3 credentials
        self._configure_s3_credentials(con)
        
        state_path = self._get_state_path()
        
        try:
            # Check if file exists
            result = con.execute(f"SELECT COUNT(*) FROM read_json_auto('{state_path}')").fetchone()
            if result[0] == 0:
                return None
            
            # Read watermark
            result = con.execute(f"SELECT watermark FROM read_json_auto('{state_path}')").fetchone()
            if result and result[0]:
                watermark_str = result[0]
                return datetime.fromisoformat(watermark_str.replace('Z', '+00:00'))
            
        except Exception as e:
            logger.debug("Watermark file not found or invalid: %s", str(e))
            return None
        finally:
            con.close()
        
        return None
    
    def _read_watermark_from_local(self) -> Optional[datetime]:
        """Read watermark from local file system."""
        state_path = Path(self._get_state_path())
        
        if not state_path.exists():
            return None
        
        try:
            with open(state_path, 'r') as f:
                data = json.load(f)
                watermark_str = data.get('watermark')
                if watermark_str:
                    return datetime.fromisoformat(watermark_str.replace('Z', '+00:00'))
        except Exception as e:
            logger.warning("Error reading local watermark: %s", str(e))
        
        return None
    
    def write_watermark(self, watermark: datetime) -> bool:
        """
        Write watermark to state storage.
        
        Args:
            watermark: Timestamp to persist as watermark
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            if self.is_s3:
                return self._write_watermark_to_s3(watermark)
            else:
                return self._write_watermark_to_local(watermark)
        except Exception as e:
            logger.error("Failed to write watermark: %s", str(e))
            return False
    
    def _write_watermark_to_s3(self, watermark: datetime) -> bool:
        """Write watermark to S3."""
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        
        # Configure S3 credentials
        self._configure_s3_credentials(con)
        
        # Create watermark data
        watermark_data = {
            'watermark': watermark.isoformat(),
            'updated_at': datetime.utcnow().isoformat()
        }
        
        # Write to S3
        state_path = self._get_state_path()
        
        try:
            # Create temporary table with watermark data
            con.execute("CREATE TABLE watermark_data AS SELECT * FROM (VALUES (?, ?)) AS t(watermark, updated_at)", 
                       [watermark_data['watermark'], watermark_data['updated_at']])
            
            # Write as JSON
            con.execute(f"COPY watermark_data TO '{state_path}' (FORMAT JSON);")
            con.execute("DROP TABLE watermark_data;")
            
            logger.info("Watermark written to S3: %s", watermark.isoformat())
            return True
            
        except Exception as e:
            logger.error("Failed to write watermark to S3: %s", str(e))
            return False
        finally:
            con.close()
    
    def _write_watermark_to_local(self, watermark: datetime) -> bool:
        """Write watermark to local file system."""
        state_path = Path(self._get_state_path())
        state_path.parent.mkdir(parents=True, exist_ok=True)
        
        watermark_data = {
            'watermark': watermark.isoformat(),
            'updated_at': datetime.utcnow().isoformat()
        }
        
        try:
            with open(state_path, 'w') as f:
                json.dump(watermark_data, f, indent=2)
            
            logger.info("Watermark written to local: %s", watermark.isoformat())
            return True
            
        except Exception as e:
            logger.error("Failed to write local watermark: %s", str(e))
            return False
    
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

# Global watermark manager instance
watermark_manager = WatermarkManager()

def get_watermark_manager() -> WatermarkManager:
    """Get the global watermark manager instance."""
    return watermark_manager
