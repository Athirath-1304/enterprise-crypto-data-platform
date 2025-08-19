"""
Test module to simulate bad data scenarios for testing data quality validation.
This helps test the alerting and retry mechanisms in Airflow.
"""

import random
from typing import List, Dict, Any
from .extract import fetch_markets

def simulate_bad_data_scenario(scenario: str = "null_prices") -> List[Dict[str, Any]]:
    """
    Simulate different bad data scenarios for testing.
    
    Args:
        scenario: Type of bad data to simulate
            - "null_prices": Some cryptocurrencies have null prices
            - "invalid_types": Wrong data types in critical fields
            - "empty_data": Empty or missing data
            - "duplicate_symbols": Duplicate cryptocurrency symbols
            - "out_of_range": Values outside reasonable bounds
            - "normal": Normal data (for comparison)
    
    Returns:
        List of dictionaries representing bad crypto data
    """
    
    if scenario == "normal":
        # Return normal data for comparison
        return fetch_markets()
    
    # Base data structure
    base_data = [
        {
            "id": "bitcoin",
            "symbol": "BTC",
            "name": "Bitcoin",
            "current_price": 45000.0,
            "market_cap": 850000000000,
            "total_volume": 25000000000,
            "high_24h": 46000.0,
            "low_24h": 44000.0,
            "price_change_percentage_24h": 2.5,
            "last_updated": "2025-08-19T20:00:00.000Z"
        },
        {
            "id": "ethereum",
            "symbol": "ETH",
            "name": "Ethereum",
            "current_price": 3200.0,
            "market_cap": 380000000000,
            "total_volume": 15000000000,
            "high_24h": 3300.0,
            "low_24h": 3100.0,
            "price_change_percentage_24h": -1.2,
            "last_updated": "2025-08-19T20:00:00.000Z"
        },
        {
            "id": "cardano",
            "symbol": "ADA",
            "name": "Cardano",
            "current_price": 0.45,
            "market_cap": 15000000000,
            "total_volume": 800000000,
            "high_24h": 0.47,
            "low_24h": 0.43,
            "price_change_percentage_24h": 1.8,
            "last_updated": "2025-08-19T20:00:00.000Z"
        }
    ]
    
    if scenario == "null_prices":
        # Some cryptocurrencies have null prices
        bad_data = base_data.copy()
        bad_data[1]["current_price"] = None  # Ethereum has null price
        bad_data[2]["current_price"] = None  # Cardano has null price
        return bad_data
    
    elif scenario == "invalid_types":
        # Wrong data types in critical fields
        bad_data = base_data.copy()
        bad_data[0]["current_price"] = "not_a_number"  # String instead of float
        bad_data[1]["symbol"] = 123  # Number instead of string
        bad_data[2]["last_updated"] = None  # Null timestamp
        return bad_data
    
    elif scenario == "empty_data":
        # Empty or missing data
        return []  # Empty list
    
    elif scenario == "duplicate_symbols":
        # Duplicate cryptocurrency symbols
        bad_data = base_data.copy()
        bad_data[1]["symbol"] = "BTC"  # Duplicate BTC symbol
        bad_data[2]["symbol"] = "BTC"  # Another duplicate
        return bad_data
    
    elif scenario == "out_of_range":
        # Values outside reasonable bounds
        bad_data = base_data.copy()
        bad_data[0]["current_price"] = -1000.0  # Negative price
        bad_data[1]["price_change_percentage_24h"] = 9999.0  # Unrealistic gain
        bad_data[2]["market_cap"] = -5000000000  # Negative market cap
        return bad_data
    
    elif scenario == "mixed_issues":
        # Combination of multiple issues
        bad_data = base_data.copy()
        bad_data[0]["current_price"] = None  # Null price
        bad_data[1]["symbol"] = "BTC"  # Duplicate symbol
        bad_data[2]["price_change_percentage_24h"] = "invalid"  # Wrong type
        return bad_data
    
    else:
        raise ValueError(f"Unknown scenario: {scenario}")

def get_test_scenarios() -> List[str]:
    """Get list of available test scenarios."""
    return [
        "normal",
        "null_prices", 
        "invalid_types",
        "empty_data",
        "duplicate_symbols",
        "out_of_range",
        "mixed_issues"
    ]

def test_data_quality_validation():
    """Test data quality validation with different scenarios."""
    from .schema import validate_dataframe
    from .transform import transform
    import pandas as pd
    
    scenarios = get_test_scenarios()
    
    print("Testing data quality validation scenarios:")
    print("=" * 50)
    
    for scenario in scenarios:
        print(f"\nScenario: {scenario}")
        try:
            # Get test data
            test_data = simulate_bad_data_scenario(scenario)
            
            if not test_data:
                print("  Result: Empty data - validation will fail")
                continue
            
            # Try to transform and validate
            df = transform(test_data)
            is_valid, errors = validate_dataframe(df)
            
            if is_valid:
                print(f"  Result: ✅ PASSED - {len(df)} rows validated")
            else:
                print(f"  Result: ❌ FAILED - {len(errors)} errors")
                for error in errors:
                    print(f"    - {error}")
                    
        except Exception as e:
            print(f"  Result: ❌ EXCEPTION - {str(e)}")

if __name__ == "__main__":
    test_data_quality_validation()
