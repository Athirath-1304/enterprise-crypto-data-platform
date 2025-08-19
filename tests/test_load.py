"""
Unit tests for load module.
Tests upsert functionality and Parquet writing operations.
"""

import pytest
import tempfile
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch, MagicMock

from etl.load import write_partitioned_parquet, upsert_parquet


class TestLoadModule:
    """Test cases for load module functions."""
    
    def setup_method(self):
        """Set up test data."""
        self.test_data = pd.DataFrame({
            'symbol': ['BTC', 'ETH', 'ADA'],
            'price': [45000.0, 3200.0, 0.45],
            'volume_24h': [25000000000, 15000000000, 800000000],
            'market_cap': [850000000000, 380000000000, 15000000000],
            'price_change_24h': [2.5, -1.2, 1.8],
            'last_updated': [
                datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc),
                datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc),
                datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            ]
        })
    
    def test_write_partitioned_parquet_empty_df(self):
        """Test writing empty DataFrame."""
        empty_df = pd.DataFrame()
        result = write_partitioned_parquet(empty_df)
        assert result == ""
    
    @patch('etl.load.SETTINGS')
    def test_write_partitioned_parquet_local(self, mock_settings):
        """Test writing Parquet to local file system."""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_settings.out_base = temp_dir
            
            result = write_partitioned_parquet(self.test_data)
            
            # Verify file was created
            assert result != ""
            assert Path(result).exists()
            
            # Verify content
            df_read = pd.read_parquet(result)
            assert len(df_read) == 3
            assert list(df_read.columns) == list(self.test_data.columns)
    
    @patch('etl.load.SETTINGS')
    @patch('etl.load.duckdb.connect')
    def test_write_partitioned_parquet_s3(self, mock_connect, mock_settings):
        """Test writing Parquet to S3."""
        # Mock DuckDB connection
        mock_con = MagicMock()
        mock_connect.return_value = mock_con
        
        mock_settings.out_base = "s3://bucket/path"
        
        result = write_partitioned_parquet(self.test_data)
        
        # Verify DuckDB operations were called
        assert result != ""
        mock_con.execute.assert_called()
        mock_con.register.assert_called()
        mock_con.unregister.assert_called()
        mock_con.close.assert_called()
    
    def test_upsert_parquet_empty_df(self):
        """Test upsert with empty DataFrame."""
        empty_df = pd.DataFrame()
        result = upsert_parquet(empty_df, "2025-08-19")
        assert result == ""
    
    @patch('etl.load.SETTINGS')
    @patch('etl.load.duckdb.connect')
    def test_upsert_parquet_new_data(self, mock_connect, mock_settings):
        """Test upsert with new data (no existing data)."""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_settings.out_base = temp_dir
            
            # Mock DuckDB connection
            mock_con = MagicMock()
            mock_connect.return_value = mock_con
            
            # Mock no existing files
            mock_con.execute.return_value.fetchone.return_value = (0,)
            
            result = upsert_parquet(self.test_data, "2025-08-19")
            
            # Verify operations
            assert result != ""
            mock_con.register.assert_called_with("new_data", self.test_data)
            mock_con.execute.assert_called()
            mock_con.unregister.assert_called_with("new_data")
    
    @patch('etl.load.SETTINGS')
    @patch('etl.load.duckdb.connect')
    def test_upsert_parquet_with_existing_data(self, mock_connect, mock_settings):
        """Test upsert with existing data (deduplication)."""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_settings.out_base = temp_dir
            
            # Mock DuckDB connection
            mock_con = MagicMock()
            mock_connect.return_value = mock_con
            
            # Mock existing files
            mock_con.execute.return_value.fetchone.side_effect = [
                (1,),  # Existing files count
                None,  # Create existing_data table
                None,  # Create upserted_data table
                None,  # Copy to output
                (3,),  # New data count
                (2,),  # Existing data count
                (4,),  # Final data count
                None,  # Drop existing_data
                None   # Drop upserted_data
            ]
            
            result = upsert_parquet(self.test_data, "2025-08-19")
            
            # Verify operations
            assert result != ""
            mock_con.register.assert_called_with("new_data", self.test_data)
            mock_con.execute.assert_called()
            mock_con.unregister.assert_called_with("new_data")
    
    @patch('etl.load.SETTINGS')
    def test_upsert_parquet_deduplication_logic(self, mock_settings):
        """Test deduplication logic with duplicate data."""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_settings.out_base = temp_dir
            
            # Create duplicate data
            duplicate_data = pd.DataFrame({
                'symbol': ['BTC', 'BTC', 'ETH'],
                'price': [45000.0, 46000.0, 3200.0],
                'volume_24h': [25000000000, 26000000000, 15000000000],
                'market_cap': [850000000000, 860000000000, 380000000000],
                'price_change_24h': [2.5, 3.0, -1.2],
                'last_updated': [
                    datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc),
                    datetime(2025, 8, 19, 13, 0, 0, tzinfo=timezone.utc),  # Later timestamp
                    datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
                ]
            })
            
            # Write initial data
            initial_path = write_partitioned_parquet(self.test_data)
            
            # Upsert with duplicate data
            result_path = upsert_parquet(duplicate_data, "2025-08-19")
            
            # Verify files exist
            assert Path(initial_path).exists()
            assert Path(result_path).exists()
    
    def test_upsert_parquet_invalid_date(self):
        """Test upsert with invalid date format."""
        with pytest.raises(Exception):
            upsert_parquet(self.test_data, "invalid-date")
    
    @patch('etl.load.SETTINGS')
    @patch('etl.load.duckdb.connect')
    def test_upsert_parquet_s3_credentials(self, mock_connect, mock_settings):
        """Test S3 credential configuration in upsert."""
        mock_settings.out_base = "s3://bucket/path"
        
        # Mock DuckDB connection
        mock_con = MagicMock()
        mock_connect.return_value = mock_con
        
        # Mock no existing files
        mock_con.execute.return_value.fetchone.return_value = (0,)
        
        with patch.dict('os.environ', {
            'AWS_REGION': 'us-east-1',
            'AWS_ACCESS_KEY_ID': 'test-key',
            'AWS_SECRET_ACCESS_KEY': 'test-secret'
        }):
            result = upsert_parquet(self.test_data, "2025-08-19")
            
            # Verify S3 configuration was called
            assert result != ""
            # Check that S3 settings were configured
            mock_con.execute.assert_any_call("SET s3_region='us-east-1';")
            mock_con.execute.assert_any_call("SET s3_access_key_id='test-key';")
            mock_con.execute.assert_any_call("SET s3_secret_access_key='test-secret';")


if __name__ == "__main__":
    pytest.main([__file__])
