# Day-5: Advanced ETL Pipeline Features

This document describes the advanced features implemented in Day-5 of the crypto prices ETL pipeline.

## 🎯 Features Implemented

### 1. Incremental Ingestion with Watermark Persistence
- **State Management**: Persistent watermark tracking for incremental processing
- **Storage Options**: Supports both local file system and S3 state storage
- **Automatic Recovery**: Resumes from last processed timestamp on restart

### 2. Idempotent Upserts with Deduplication
- **DuckDB Merge Logic**: Efficient upsert operations using DuckDB
- **Deduplication**: Removes duplicates by `(symbol, timestamp)` keeping latest
- **Atomic Operations**: Ensures data consistency during updates

### 3. Backfill Support
- **Date Range Processing**: Process specific date ranges via Airflow parameters
- **Flexible Scheduling**: Support for historical data reprocessing
- **Parameterized Execution**: `start_date` and `end_date` via DAG run configuration

### 4. Observability & Metrics
- **Execution Metrics**: Track row counts, validation failures, execution time
- **Parquet Storage**: Metrics stored in partitioned Parquet format
- **Streamlit Ready**: Metrics format compatible with dashboard visualization

### 5. CI/CD Polish
- **Unit Tests**: Comprehensive pytest test suite
- **Code Quality**: Pre-commit hooks with black, isort, flake8
- **Security**: Bandit security linting
- **Type Checking**: MyPy integration (optional)

## 📁 File Structure

```
google_data_eng_bootcamp/
├── etl/
│   ├── state.py          # Watermark management
│   ├── metrics.py        # Metrics collection
│   ├── load.py           # Enhanced with upsert logic
│   └── main.py           # Updated with incremental processing
├── dags/
│   └── crypto_prices_dag.py  # Backfill support
├── tests/
│   ├── test_state.py     # State management tests
│   └── test_load.py      # Load module tests
├── scripts/
│   └── backfill.py       # Backfill helper script
├── .pre-commit-config.yaml  # Code quality hooks
└── README_DAY5.md        # This file
```

## 🚀 Usage Examples

### 1. Normal Daily Processing
```bash
# Trigger normal daily run
docker compose exec airflow-webserver airflow dags trigger crypto_prices_pipeline
```

### 2. Backfill Historical Data
```bash
# Backfill last 7 days
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19

# Dry run to see what would be processed
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --dry-run

# List dates that would be processed
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --list-dates
```

### 3. Manual ETL Execution
```bash
# Run with specific date
docker compose exec airflow-webserver python -c "
from etl.main import run
run(ingestion_date='2025-08-19', dag_run_id='manual', task_id='test')
"
```

### 4. Testing
```bash
# Run all tests
docker compose exec airflow-webserver python -m pytest tests/ -v

# Run specific test file
docker compose exec airflow-webserver python -m pytest tests/test_state.py -v

# Run with coverage
docker compose exec airflow-webserver python -m pytest tests/ --cov=etl --cov-report=html
```

### 5. Code Quality
```bash
# Install pre-commit hooks
docker compose exec airflow-webserver pre-commit install

# Run all hooks manually
docker compose exec airflow-webserver pre-commit run --all-files

# Run specific hook
docker compose exec airflow-webserver pre-commit run black --all-files
```

## 📊 Data Flow

### Incremental Processing Flow
1. **Read Watermark**: Load last processed timestamp from state storage
2. **Extract Data**: Fetch new data from API
3. **Transform**: Apply data quality checks and transformations
4. **Upsert**: Merge with existing data, deduplicate by (symbol, timestamp)
5. **Update Watermark**: Persist new timestamp to state storage
6. **Collect Metrics**: Track execution statistics

### Backfill Processing Flow
1. **Parse Parameters**: Extract start_date and end_date from DAG run config
2. **Date Validation**: Ensure current execution date is within backfill range
3. **Process Date**: Run ETL for specific date with upsert logic
4. **Continue**: Airflow handles looping through date range

## 🔧 Configuration

### Environment Variables
```bash
# S3 Configuration
OUT_BASE=s3://gde-crypto-lake-athirathb13/crypto_prices
AWS_REGION=us-east-2

# State Storage (optional override)
STATE_BASE=s3://gde-crypto-lake-athirathb13/_state
```

### Airflow DAG Configuration
```python
# Backfill parameters (passed via DAG run config)
{
    "start_date": "2025-08-13",
    "end_date": "2025-08-19"
}
```

## 📈 Metrics Schema

Metrics are stored in Parquet format with the following schema:

```python
{
    'dag_run_id': str,           # Airflow DAG run ID
    'task_id': str,              # Airflow task ID
    'run_date': str,             # Date of execution (YYYY-MM-DD)
    'start_time': str,           # ISO timestamp
    'end_time': str,             # ISO timestamp
    'execution_time_seconds': float,  # Duration in seconds
    'input_rows': int,           # Number of input rows
    'output_rows': int,          # Number of output rows
    'validation_error_count': int,    # Number of validation errors
    'validation_errors': str,    # Semicolon-separated error messages
    'watermark_before': str,     # Watermark before processing
    'watermark_after': str,      # Watermark after processing
    'success': bool,             # Whether run was successful
    'created_at': str            # ISO timestamp of metric creation
}
```

## 🧪 Testing Strategy

### Unit Tests
- **State Management**: Watermark read/write operations
- **Load Operations**: Upsert logic and Parquet writing
- **Mocking**: S3 operations and external dependencies

### Integration Tests
- **End-to-End**: Complete ETL pipeline execution
- **Backfill**: Date range processing validation
- **Error Handling**: Failure scenarios and recovery

### Code Quality Tests
- **Formatting**: Black code formatting
- **Imports**: isort import organization
- **Linting**: Flake8 style and error checking
- **Security**: Bandit security analysis

## 🔍 Monitoring & Debugging

### Logs
```bash
# View Airflow scheduler logs
docker compose logs -f airflow-scheduler

# View specific task logs
docker compose exec airflow-webserver airflow tasks logs crypto_prices_pipeline run_crypto_etl <run_id>
```

### S3 Data Inspection
```bash
# List data files
aws s3 ls s3://gde-crypto-lake-athirathb13/crypto_prices/ --recursive

# List metrics files
aws s3 ls s3://gde-crypto-lake-athirathb13/metrics/ --recursive

# List state files
aws s3 ls s3://gde-crypto-lake-athirathb13/_state/ --recursive
```

### Watermark Inspection
```bash
# Check current watermark
docker compose exec airflow-webserver python -c "
from etl.state import get_watermark_manager
wm = get_watermark_manager()
print('Current watermark:', wm.read_watermark())
"
```

## 🚨 Troubleshooting

### Common Issues

1. **Watermark Not Updating**
   - Check S3 permissions for state storage
   - Verify AWS credentials in container
   - Check logs for state write errors

2. **Upsert Failures**
   - Verify DuckDB httpfs extension installation
   - Check S3 path permissions
   - Validate Parquet file format

3. **Backfill Not Processing**
   - Verify date format in DAG run config
   - Check execution date is within range
   - Review Airflow task logs

4. **Metrics Not Writing**
   - Check metrics directory permissions
   - Verify DataFrame structure
   - Review error logs for write failures

### Debug Commands
```bash
# Test state management
docker compose exec airflow-webserver python -c "
from etl.state import get_watermark_manager
wm = get_watermark_manager()
print('State path:', wm._get_state_path())
print('Is S3:', wm.is_s3)
"

# Test metrics collection
docker compose exec airflow-webserver python -c "
from etl.metrics import get_metrics_collector
mc = get_metrics_collector()
print('Metrics base:', mc.metrics_base)
print('Is S3:', mc.is_s3)
"

# Test upsert logic
docker compose exec airflow-webserver python -c "
import pandas as pd
from etl.load import upsert_parquet
df = pd.DataFrame({'symbol': ['BTC'], 'price': [45000]})
result = upsert_parquet(df, '2025-08-19')
print('Upsert result:', result)
"
```

## 🔮 Future Enhancements

1. **Streamlit Dashboard**: Visualize metrics and pipeline health
2. **Alerting Integration**: Slack/Teams notifications for failures
3. **Data Lineage**: Track data transformations and dependencies
4. **Performance Optimization**: Parallel processing for large datasets
5. **Schema Evolution**: Handle schema changes gracefully

## 📚 Additional Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [Pandas Documentation](https://pandas.pydata.org/docs/)
- [Pre-commit Documentation](https://pre-commit.com/)
- [Pytest Documentation](https://docs.pytest.org/)
