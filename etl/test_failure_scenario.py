"""
Test script to simulate data quality failures in Airflow.
This can be used to test the retry and alerting mechanisms.
"""

import os
import sys
from .test_bad_data import simulate_bad_data_scenario
from .extract import fetch_markets
from .transform import transform

def test_with_bad_data():
    """Test the ETL pipeline with bad data to trigger validation failures."""
    
    # Check if we should use bad data (set via environment variable)
    scenario = os.environ.get('BAD_DATA_SCENARIO', 'normal')
    
    print(f"Testing ETL pipeline with scenario: {scenario}")
    
    if scenario == 'normal':
        # Use real data
        data = fetch_markets()
    else:
        # Use simulated bad data
        data = simulate_bad_data_scenario(scenario)
    
    # This will fail if data quality validation fails
    df = transform(data)
    print(f"✅ Success! Processed {len(df)} rows")
    return df

if __name__ == "__main__":
    test_with_bad_data()
