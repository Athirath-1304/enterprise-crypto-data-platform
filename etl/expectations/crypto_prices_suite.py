"""
Great Expectations data quality suite for Crypto ETL Pipeline.
Defines expectations for data quality validation.
"""

from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.data_context import BaseDataContext
from great_expectations.data_context.types.resource_identifiers import GeCloudIdentifier
from great_expectations.execution_engine import PandasExecutionEngine
from great_expectations.validator.validator import Validator
import pandas as pd
import logging

logger = logging.getLogger(__name__)


class CryptoPricesDataQualitySuite:
    """Data quality validation suite for crypto prices data."""
    
    def __init__(self, context: BaseDataContext = None):
        self.context = context or BaseDataContext(project_config_dir="./great_expectations")
        self.suite_name = "crypto_prices_suite"
        
    def create_suite(self):
        """Create the expectation suite."""
        suite = self.context.create_expectation_suite(
            expectation_suite_name=self.suite_name,
            overwrite_existing=True
        )
        
        # Add expectations
        self._add_schema_expectations(suite)
        self._add_data_quality_expectations(suite)
        self._add_business_logic_expectations(suite)
        
        # Save suite
        self.context.save_expectation_suite(suite)
        logger.info(f"Created expectation suite: {self.suite_name}")
        
        return suite
    
    def _add_schema_expectations(self, suite):
        """Add schema-related expectations."""
        # Column existence
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_table_columns_to_match_ordered_list",
                kwargs={
                    "column_list": [
                        "symbol", "price", "volume_24h", "market_cap",
                        "price_change_24h", "last_updated", "ingestion_date"
                    ]
                }
            )
        )
        
        # Column types
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_of_type",
                kwargs={
                    "column": "symbol",
                    "type_": "str"
                }
            )
        )
        
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_of_type",
                kwargs={
                    "column": "price",
                    "type_": "float"
                }
            )
        )
        
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_of_type",
                kwargs={
                    "column": "volume_24h",
                    "type_": "float"
                }
            )
        )
        
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_of_type",
                kwargs={
                    "column": "market_cap",
                    "type_": "float"
                }
            )
        )
        
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_of_type",
                kwargs={
                    "column": "price_change_24h",
                    "type_": "float"
                }
            )
        )
    
    def _add_data_quality_expectations(self, suite):
        """Add data quality expectations."""
        # No null values in critical columns
        for column in ["symbol", "price", "last_updated"]:
            suite.add_expectation(
                self.context.build_expectation_configuration(
                    expectation_type="expect_column_values_to_not_be_null",
                    kwargs={"column": column}
                )
            )
        
        # Price should be positive
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_between",
                kwargs={
                    "column": "price",
                    "min_value": 0.0,
                    "max_value": None
                }
            )
        )
        
        # Volume should be non-negative
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_between",
                kwargs={
                    "column": "volume_24h",
                    "min_value": 0.0,
                    "max_value": None
                }
            )
        )
        
        # Market cap should be positive
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_between",
                kwargs={
                    "column": "market_cap",
                    "min_value": 0.0,
                    "max_value": None
                }
            )
        )
        
        # Price change should be reasonable (-100% to +1000%)
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_between",
                kwargs={
                    "column": "price_change_24h",
                    "min_value": -100.0,
                    "max_value": 1000.0
                }
            )
        )
        
        # Symbol should be uppercase
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_match_regex",
                kwargs={
                    "column": "symbol",
                    "regex": "^[A-Z0-9]+$"
                }
            )
        )
        
        # Symbol length should be reasonable (1-10 characters)
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_value_lengths_to_be_between",
                kwargs={
                    "column": "symbol",
                    "min_value": 1,
                    "max_value": 10
                }
            )
        )
    
    def _add_business_logic_expectations(self, suite):
        """Add business logic expectations."""
        # Expected symbols should be present
        expected_symbols = ["BTC", "ETH", "ADA", "SOL", "BNB", "DOGE", "XRP", "DOT", "AVAX", "MATIC"]
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_in_set",
                kwargs={
                    "column": "symbol",
                    "value_set": expected_symbols
                }
            )
        )
        
        # Data should be recent (within last hour)
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_column_values_to_be_between",
                kwargs={
                    "column": "last_updated",
                    "min_value": "now-1h",
                    "max_value": "now",
                    "parse_strings_as_datetimes": True
                }
            )
        )
        
        # Row count should be reasonable (5-20 records)
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_table_row_count_to_be_between",
                kwargs={
                    "min_value": 5,
                    "max_value": 20
                }
            )
        )
        
        # No duplicate symbols
        suite.add_expectation(
            self.context.build_expectation_configuration(
                expectation_type="expect_compound_columns_to_be_unique",
                kwargs={
                    "column_list": ["symbol", "last_updated"]
                }
            )
        )
    
    def validate_data(self, df: pd.DataFrame) -> dict:
        """Validate data against the expectation suite."""
        try:
            # Create batch request
            batch_request = RuntimeBatchRequest(
                datasource_name="pandas_datasource",
                data_connector_name="default_runtime_data_connector_name",
                data_asset_name="crypto_prices",
                runtime_parameters={"batch_data": df},
                batch_identifiers={"default_identifier_name": "default_identifier"}
            )
            
            # Get validator
            validator = self.context.get_validator(
                batch_request=batch_request,
                expectation_suite_name=self.suite_name
            )
            
            # Run validation
            results = validator.validate()
            
            # Process results
            validation_results = {
                "success": results.success,
                "statistics": results.statistics,
                "results": []
            }
            
            for result in results.run_results:
                for expectation_result in result["validation_result"]["results"]:
                    validation_results["results"].append({
                        "expectation_type": expectation_result["expectation_config"]["expectation_type"],
                        "success": expectation_result["success"],
                        "column": expectation_result["expectation_config"]["kwargs"].get("column"),
                        "message": expectation_result.get("result", {}).get("unexpected_list", [])
                    })
            
            # Log results
            if validation_results["success"]:
                logger.info("Data quality validation PASSED")
            else:
                logger.error("Data quality validation FAILED")
                failed_expectations = [
                    r for r in validation_results["results"] 
                    if not r["success"]
                ]
                for failed in failed_expectations:
                    logger.error(f"Failed: {failed['expectation_type']} - {failed['message']}")
            
            return validation_results
            
        except Exception as e:
            logger.error(f"Data quality validation error: {e}")
            return {
                "success": False,
                "error": str(e),
                "results": []
            }


def create_data_quality_suite():
    """Factory function to create and configure the data quality suite."""
    suite = CryptoPricesDataQualitySuite()
    return suite.create_suite()


def validate_crypto_data(df: pd.DataFrame) -> dict:
    """Convenience function to validate crypto data."""
    suite = CryptoPricesDataQualitySuite()
    return suite.validate_data(df)


if __name__ == "__main__":
    # Example usage
    import pandas as pd
    
    # Sample data
    sample_data = pd.DataFrame({
        "symbol": ["BTC", "ETH", "ADA"],
        "price": [45000.0, 3200.0, 0.45],
        "volume_24h": [25000000000, 15000000000, 800000000],
        "market_cap": [850000000000, 380000000000, 15000000000],
        "price_change_24h": [2.5, -1.2, 1.8],
        "last_updated": pd.Timestamp.now(),
        "ingestion_date": "2025-08-19"
    })
    
    # Create suite and validate
    suite = CryptoPricesDataQualitySuite()
    suite.create_suite()
    results = suite.validate_data(sample_data)
    
    print(f"Validation success: {results['success']}")
    print(f"Results: {results['results']}")
