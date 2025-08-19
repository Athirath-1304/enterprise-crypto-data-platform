# 🚀 Crypto ETL Pipeline - Production Data Engineering Project

A comprehensive, production-ready ETL pipeline for cryptocurrency price data with Apache Airflow orchestration, S3 storage, and advanced monitoring capabilities.

## 📋 Project Overview

This project demonstrates enterprise-grade data engineering practices including:
- **Incremental Data Processing** with watermark persistence
- **Idempotent Upserts** with deduplication
- **Backfill Support** for historical data reprocessing
- **Comprehensive Observability** with metrics collection
- **Airflow Orchestration** with monitoring and alerting
- **Streamlit Dashboard** for real-time monitoring
- **CI/CD Integration** with testing and code quality

## 🏗️ Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   CoinGecko     │    │   Apache        │    │   AWS S3        │
│   API           │───▶│   Airflow       │───▶│   Data Lake     │
│                 │    │   (Docker)      │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │                        │
                                ▼                        ▼
                       ┌─────────────────┐    ┌─────────────────┐
                       │   Streamlit     │    │   AWS Athena    │
                       │   Dashboard     │    │   (Querying)    │
                       └─────────────────┘    └─────────────────┘
```

## 🎯 Features

### Day-1: Basic ETL Pipeline
- ✅ Extract data from CoinGecko API
- ✅ Transform and validate data with Pandera
- ✅ Load to partitioned Parquet files
- ✅ Error handling and retries

### Day-2: Airflow Orchestration
- ✅ Docker-based Airflow setup
- ✅ Custom DAG with PythonOperator
- ✅ Scheduled daily execution
- ✅ Containerized ETL code

### Day-3: Data Quality & Alerting
- ✅ Pandera schema validation
- ✅ Comprehensive data quality checks
- ✅ Alerting system (email/logging)
- ✅ Failure simulation and testing

### Day-4: S3 Cloud Storage
- ✅ DuckDB S3 integration with httpfs
- ✅ Partitioned Parquet storage
- ✅ AWS credentials management
- ✅ Cloud-native data lake

### Day-5: Advanced Features
- ✅ **Incremental ingestion** with watermark persistence
- ✅ **Idempotent upserts** with deduplication
- ✅ **Backfill support** for historical data
- ✅ **Comprehensive metrics** collection
- ✅ **Unit testing** with pytest
- ✅ **Code quality** with pre-commit hooks

### Day-6: Monitoring & Documentation
- ✅ **Enhanced testing** with ≥80% coverage
- ✅ **Airflow monitoring** with callbacks and SLA
- ✅ **Streamlit dashboard** with trends and freshness
- ✅ **Comprehensive documentation** and guides

## 🚀 Quick Start

### Prerequisites
- Docker and Docker Compose
- AWS CLI configured with S3 access
- Python 3.11+

### 1. Clone and Setup
```bash
git clone <repository-url>
cd google_data_eng_bootcamp

# Create S3 bucket (replace with your unique suffix)
aws s3 mb s3://gde-crypto-lake-<your-unique-suffix>

# Update docker-compose.yaml with your bucket name
# Replace 'gde-crypto-lake-athirathb13' with your bucket
```

### 2. Start Airflow
```bash
# Build and start services
docker compose build
docker compose up -d airflow-webserver airflow-scheduler

# Access Airflow UI: http://localhost:8080
# Login: airflow / airflow
```

### 3. Run ETL Pipeline
```bash
# Trigger manual run
docker compose exec airflow-webserver airflow dags trigger crypto_prices_pipeline

# Or enable the DAG in Airflow UI for scheduled runs
```

### 4. View Dashboard
```bash
# Install dashboard dependencies
pip install -r dashboard/requirements.txt

# Run Streamlit dashboard
cd dashboard
streamlit run streamlit_app.py

# Access dashboard: http://localhost:8501
```

## 📊 Data Structure

### S3 Data Lake Layout
```
s3://gde-crypto-lake-<suffix>/
├── crypto_prices/
│   ├── _state/
│   │   └── watermark.json                    # Incremental processing state
│   ├── ingestion_date=YYYY-MM-DD/
│   │   └── part-0000.parquet                 # Partitioned crypto data
│   └── metrics/date=YYYY-MM-DD/
│       └── metrics-<run_id>.parquet          # Pipeline execution metrics
```

### Data Schema
```python
# Crypto Prices Schema
{
    'symbol': str,           # Cryptocurrency symbol (BTC, ETH, etc.)
    'price': float,          # Current price in USD
    'volume_24h': float,     # 24-hour trading volume
    'market_cap': float,     # Market capitalization
    'price_change_24h': float, # 24-hour price change percentage
    'last_updated': datetime # Timestamp of last update
}

# Metrics Schema
{
    'dag_run_id': str,       # Airflow DAG run identifier
    'task_id': str,          # Airflow task identifier
    'run_date': str,         # Date of execution (YYYY-MM-DD)
    'execution_time_seconds': float, # Pipeline duration
    'input_rows': int,       # Number of input records
    'output_rows': int,      # Number of output records
    'success': bool,         # Whether run was successful
    'watermark_before': str, # Watermark before processing
    'watermark_after': str,  # Watermark after processing
    'created_at': str        # Timestamp of metric creation
}
```

## 🔧 Advanced Usage

### Backfill Historical Data
```bash
# Backfill last 7 days
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19

# Dry run to see what would be processed
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --dry-run

# Via Airflow UI: Trigger DAG with config
{
    "start_date": "2025-08-13",
    "end_date": "2025-08-19"
}
```

### Testing
```bash
# Run all tests
docker compose exec airflow-webserver python -m pytest tests/ -v

# Run with coverage
docker compose exec airflow-webserver python -m pytest tests/ --cov=etl --cov-report=html

# Code quality checks
docker compose exec airflow-webserver pre-commit run --all-files
```

### Monitoring
```bash
# View Airflow logs
docker compose logs -f airflow-scheduler

# Check S3 data
aws s3 ls s3://gde-crypto-lake-<suffix>/crypto_prices/ --recursive

# Monitor watermark
aws s3 cp s3://gde-crypto-lake-<suffix>/crypto_prices/_state/watermark.json -
```

## 📈 Dashboard Features

The Streamlit dashboard provides:
- **Real-time metrics** visualization
- **Data freshness** indicators
- **Performance trends** over time
- **Success/failure** rate monitoring
- **Interactive filtering** by date and symbol
- **Cryptocurrency price** visualizations

## 🧪 Testing Strategy

### Unit Tests
- **State Management**: Watermark read/write operations
- **Metrics Collection**: Schema validation and data types
- **Load Operations**: Upsert logic and Parquet writing
- **Backfill Logic**: Date range processing and validation

### Integration Tests
- **End-to-End**: Complete ETL pipeline execution
- **S3 Operations**: File reading and writing
- **Error Handling**: Failure scenarios and recovery

### Code Quality
- **Black**: Code formatting
- **isort**: Import organization
- **Flake8**: Style and error checking
- **Bandit**: Security analysis
- **MyPy**: Type checking (optional)

## 🔍 Monitoring & Alerting

### Airflow Monitoring
- **Success/Failure Callbacks**: Detailed logging and notifications
- **SLA Monitoring**: 5-minute execution time limit
- **Retry Logic**: Automatic retry on failures
- **XCom Integration**: Data passing between tasks

### Observability
- **Execution Metrics**: Duration, row counts, success rates
- **Data Quality**: Validation failures and error counts
- **Watermark Tracking**: Incremental processing state
- **Performance Trends**: Historical execution patterns

## 📚 Documentation

### Guides
- [Day-5 Features](README_DAY5.md) - Advanced ETL capabilities
- [Backfill Guide](docs/backfill-guide.md) - Historical data processing
- [Troubleshooting](docs/troubleshooting.md) - Common issues and solutions

### Screenshots
- [Airflow DAG](docs/screenshots/airflow-dag.png)
- [S3 Structure](docs/screenshots/s3-structure.png)
- [Dashboard](docs/screenshots/dashboard.png)

## 🚨 Troubleshooting

### Common Issues

1. **S3 Access Denied**
   - Verify AWS credentials in container
   - Check S3 bucket permissions
   - Ensure region matches bucket location

2. **Airflow DAG Not Running**
   - Check scheduler logs: `docker compose logs airflow-scheduler`
   - Verify DAG is unpaused in UI
   - Check for import errors in DAG file

3. **Data Quality Failures**
   - Review validation errors in logs
   - Check API response format
   - Verify schema definitions

4. **Backfill Not Processing**
   - Confirm date format in DAG run config
   - Check execution date is within range
   - Review task logs for errors

### Debug Commands
```bash
# Test ETL pipeline
docker compose exec airflow-webserver python -c "from etl.main import run; run()"

# Check S3 connectivity
docker compose exec airflow-webserver python -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL httpfs; LOAD httpfs;'); print('S3 connectivity OK')"

# Verify watermark
docker compose exec airflow-webserver python -c "from etl.state import get_watermark_manager; wm = get_watermark_manager(); print('Watermark:', wm.read_watermark())"
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Run tests: `pytest tests/ -v`
5. Run code quality: `pre-commit run --all-files`
6. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **CoinGecko API** for cryptocurrency data
- **Apache Airflow** for workflow orchestration
- **DuckDB** for efficient data processing
- **Streamlit** for interactive dashboards
- **Pandera** for data validation

---

**🎯 Ready for Production**: This pipeline implements enterprise-grade data engineering practices and is suitable for production workloads.
