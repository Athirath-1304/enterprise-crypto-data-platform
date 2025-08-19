#!/usr/bin/env python3
"""
Backfill script for Crypto ETL Pipeline.
Processes historical data for specified date ranges.
"""

import argparse
import sys
import subprocess
from datetime import datetime, date, timedelta
from pathlib import Path
import json
import logging

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def validate_date(date_str: str) -> date:
    """Validate and parse date string."""
    try:
        return datetime.strptime(date_str, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"Invalid date format: {date_str}. Use YYYY-MM-DD format.")


def generate_date_range(start_date: date, end_date: date) -> list[date]:
    """Generate list of dates between start and end (inclusive)."""
    if start_date > end_date:
        raise ValueError("Start date must be before or equal to end date")
    
    dates = []
    current_date = start_date
    while current_date <= end_date:
        dates.append(current_date)
        current_date += timedelta(days=1)
    
    return dates


def trigger_airflow_backfill(dag_id: str, start_date: str, end_date: str, dry_run: bool = False) -> bool:
    """Trigger Airflow backfill via CLI."""
    config = {
        "start_date": start_date,
        "end_date": end_date
    }
    
    if dry_run:
        logger.info(f"DRY RUN: Would trigger DAG '{dag_id}' with config: {config}")
        return True
    
    try:
        cmd = [
            "docker", "compose", "exec", "-T", "airflow-webserver",
            "airflow", "dags", "trigger", dag_id,
            "--conf", json.dumps(config)
        ]
        
        logger.info(f"Triggering DAG '{dag_id}' with config: {config}")
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        
        logger.info("Backfill triggered successfully")
        logger.debug(f"Command output: {result.stdout}")
        return True
        
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to trigger backfill: {e}")
        logger.error(f"Error output: {e.stderr}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        return False


def list_dates_in_range(start_date: date, end_date: date) -> None:
    """List all dates that would be processed."""
    dates = generate_date_range(start_date, end_date)
    
    logger.info(f"Dates to be processed ({len(dates)} total):")
    for i, d in enumerate(dates, 1):
        logger.info(f"  {i:2d}. {d.isoformat()}")


def main():
    """Main function."""
    parser = argparse.ArgumentParser(
        description="Backfill historical data for Crypto ETL Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Backfill last week
  python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19
  
  # Dry run to see what would be processed
  python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --dry-run
  
  # List dates that would be processed
  python scripts/backfill.py --start-date 2025-08-13 --end-date 2025-08-19 --list-dates
        """
    )
    
    parser.add_argument(
        "--start-date",
        required=True,
        help="Start date in YYYY-MM-DD format"
    )
    
    parser.add_argument(
        "--end-date",
        required=True,
        help="End date in YYYY-MM-DD format"
    )
    
    parser.add_argument(
        "--dag-id",
        default="crypto_prices_pipeline",
        help="Airflow DAG ID (default: crypto_prices_pipeline)"
    )
    
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be done without executing"
    )
    
    parser.add_argument(
        "--list-dates",
        action="store_true",
        help="List dates that would be processed"
    )
    
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable verbose logging"
    )
    
    args = parser.parse_args()
    
    # Set logging level
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    try:
        # Validate dates
        start_date = validate_date(args.start_date)
        end_date = validate_date(args.end_date)
        
        logger.info(f"Backfill configuration:")
        logger.info(f"  DAG ID: {args.dag_id}")
        logger.info(f"  Start Date: {start_date}")
        logger.info(f"  End Date: {end_date}")
        logger.info(f"  Dry Run: {args.dry_run}")
        
        # List dates if requested
        if args.list_dates:
            list_dates_in_range(start_date, end_date)
            return
        
        # Validate date range
        if start_date > end_date:
            logger.error("Start date must be before or equal to end date")
            sys.exit(1)
        
        # Check if dates are in the future
        today = date.today()
        future_dates = [d for d in generate_date_range(start_date, end_date) if d > today]
        if future_dates:
            logger.warning(f"Warning: {len(future_dates)} dates are in the future: {future_dates}")
            if not args.dry_run:
                response = input("Continue anyway? (y/N): ")
                if response.lower() != 'y':
                    logger.info("Backfill cancelled")
                    return
        
        # Trigger backfill
        success = trigger_airflow_backfill(
            dag_id=args.dag_id,
            start_date=args.start_date,
            end_date=args.end_date,
            dry_run=args.dry_run
        )
        
        if success:
            if args.dry_run:
                logger.info("✅ Dry run completed successfully")
            else:
                logger.info("✅ Backfill triggered successfully")
                logger.info("📊 Monitor progress in Airflow UI: http://localhost:8080")
        else:
            logger.error("❌ Backfill failed")
            sys.exit(1)
            
    except ValueError as e:
        logger.error(f"Validation error: {e}")
        sys.exit(1)
    except KeyboardInterrupt:
        logger.info("Backfill cancelled by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
