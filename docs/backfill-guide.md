# 🔄 Backfill Guide - Historical Data Processing

This guide explains how to use the backfill functionality to reprocess historical cryptocurrency data.

## 📋 Overview

Backfill allows you to reprocess data for specific date ranges, which is useful for:
- **Data Quality Issues**: Reprocessing data after fixing validation rules
- **Schema Changes**: Updating data format for new requirements
- **Missing Data**: Filling gaps in historical data
- **Testing**: Validating pipeline changes with historical data

## 🚀 Methods

### Method 1: Command Line Script (Recommended)

Use the provided backfill script for easy date range processing:

```bash
# Basic backfill
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19

# Dry run (see what would be processed)
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --dry-run

# List dates that would be processed
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --list-dates

# Custom DAG ID
python scripts/backfill.py --dag-id my_custom_dag --start-date 2025-08-13 --end-date 2025-08-19
```

### Method 2: Airflow UI

1. **Navigate to DAG**: Go to Airflow UI → DAGs → `crypto_prices_pipeline`
2. **Trigger DAG**: Click "Trigger DAG" button
3. **Add Configuration**: In the JSON config field, add:
   ```json
   {
     "start_date": "2025-08-13",
     "end_date": "2025-08-19"
   }
   ```
4. **Execute**: Click "Trigger" to start the backfill

### Method 3: Airflow CLI

```bash
# Trigger backfill via CLI
docker compose exec airflow-webserver airflow dags trigger crypto_prices_pipeline \
  --conf '{"start_date":"2025-08-13","end_date":"2025-08-19"}'
```

## 📅 Date Format

All dates must be in `YYYY-MM-DD` format:
- ✅ Valid: `2025-08-13`, `2025-01-01`, `2024-12-31`
- ❌ Invalid: `2025/08/13`, `13-08-2025`, `August 13, 2025`

## 🔍 How It Works

### Backfill Logic

1. **Date Range Validation**: Ensures start_date ≤ end_date
2. **Execution Date Check**: Only processes dates within the specified range
3. **Incremental Processing**: Each date is processed independently
4. **Watermark Management**: Watermark advances for each successful run
5. **Metrics Collection**: Individual metrics for each date processed

### Example Flow

```python
# For date range 2025-08-13 to 2025-08-19
# Airflow will create separate DAG runs for each date:

2025-08-13: Process data for 2025-08-13
2025-08-14: Process data for 2025-08-14
2025-08-15: Process data for 2025-08-15
...
2025-08-19: Process data for 2025-08-19
```

## 📊 Monitoring Backfill Progress

### Airflow UI Monitoring

1. **DAG Runs**: View all backfill runs in the DAG runs list
2. **Gantt Chart**: See execution timeline and dependencies
3. **Task Logs**: Check individual task execution logs
4. **SLA Monitoring**: Verify runs complete within 5-minute SLA

### Command Line Monitoring

```bash
# Check DAG run status
docker compose exec airflow-webserver airflow dags list-runs -d crypto_prices_pipeline

# View task logs
docker compose exec airflow-webserver airflow tasks logs crypto_prices_pipeline run_crypto_etl <run_id>

# Monitor scheduler logs
docker compose logs -f airflow-scheduler
```

### S3 Data Verification

```bash
# List all partitions
aws s3 ls s3://gde-crypto-lake-<suffix>/crypto_prices/ --recursive | grep ingestion_date=

# Check specific date partition
aws s3 ls s3://gde-crypto-lake-<suffix>/crypto_prices/ingestion_date=2025-08-13/

# Verify data content
docker compose exec airflow-webserver python -c "
import duckdb
con = duckdb.connect()
con.execute('INSTALL httpfs; LOAD httpfs;')
con.execute('SET s3_region=\\'us-east-2\\';')
df = con.execute('SELECT COUNT(*) FROM read_parquet(\\'s3://gde-crypto-lake-<suffix>/crypto_prices/ingestion_date=2025-08-13/*.parquet\\')').fetchone()
print(f'Rows in 2025-08-13: {df[0]}')
con.close()
"
```

## ⚠️ Important Considerations

### Data Deduplication

- **Upsert Logic**: Backfill uses the same upsert logic as regular runs
- **No Duplicates**: Data is deduplicated by `(symbol, timestamp)`
- **Latest Wins**: If multiple records exist for same symbol/timestamp, latest is kept

### Watermark Behavior

- **Watermark Advances**: Each successful backfill run advances the watermark
- **Incremental Processing**: Future runs will skip already processed dates
- **Manual Reset**: To reprocess already processed dates, manually reset watermark

### Resource Usage

- **Concurrent Runs**: Multiple backfill runs can execute simultaneously
- **API Rate Limits**: CoinGecko API has rate limits; backfill respects these
- **S3 Costs**: Each backfill run creates new Parquet files

## 🚨 Troubleshooting

### Common Issues

1. **Date Range Errors**
   ```bash
   # Error: Start date after end date
   python scripts/backfill.py --start-date 2025-08-19 --end-date 2025-08-13
   # Solution: Ensure start_date ≤ end_date
   ```

2. **Invalid Date Format**
   ```bash
   # Error: Invalid date format
   python scripts/backfill.py --start-date 2025/08/13 --end-date 2025-08-19
   # Solution: Use YYYY-MM-DD format
   ```

3. **DAG Not Processing Dates**
   ```bash
   # Check execution date is within backfill range
   # Verify DAG run configuration in Airflow UI
   ```

4. **S3 Access Issues**
   ```bash
   # Verify AWS credentials and permissions
   aws s3 ls s3://gde-crypto-lake-<suffix>/
   ```

### Debug Commands

```bash
# Test backfill script
python scripts/backfill.py --start-date 2025-08-19 --end-date 2025-08-19 --dry-run

# Check Airflow DAG configuration
docker compose exec airflow-webserver airflow dags show crypto_prices_pipeline

# Verify S3 connectivity
docker compose exec airflow-webserver python -c "
import duckdb
con = duckdb.connect()
con.execute('INSTALL httpfs; LOAD httpfs;')
con.execute('SET s3_region=\\'us-east-2\\';')
print('S3 connectivity OK')
con.close()
"
```

## 📈 Best Practices

### Planning Backfills

1. **Start Small**: Test with single date before large ranges
2. **Monitor Resources**: Watch API rate limits and S3 costs
3. **Verify Data**: Check output data quality after backfill
4. **Document Changes**: Record why backfill was needed

### Performance Optimization

1. **Parallel Processing**: Use multiple DAG runs for large date ranges
2. **Batch Processing**: Group related dates together
3. **Resource Monitoring**: Monitor CPU, memory, and network usage

### Data Validation

1. **Row Counts**: Verify expected number of rows per date
2. **Schema Validation**: Ensure data meets quality standards
3. **Duplicate Check**: Confirm no duplicate records
4. **Freshness Check**: Verify data timestamps are correct

## 📚 Examples

### Example 1: Single Date Backfill
```bash
# Reprocess specific date
python scripts/backfill.py --start-date 2025-08-19 --end-date 2025-08-19
```

### Example 2: Week-Long Backfill
```bash
# Reprocess entire week
python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19
```

### Example 3: Month-Long Backfill
```bash
# Reprocess entire month (use with caution)
python scripts/backfill.py --start-date 2025-08-01 --end-date 2025-08-31
```

### Example 4: Custom DAG Configuration
```bash
# Use custom DAG with specific parameters
python scripts/backfill.py \
  --dag-id crypto_prices_pipeline \
  --start-date 2025-08-13 \
  --end-date 2025-08-19
```

---

**💡 Pro Tip**: Always start with a dry run to verify your backfill configuration before executing!
