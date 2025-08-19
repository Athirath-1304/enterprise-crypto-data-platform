"""
Data quality schema for crypto prices using Pandera.
Defines validation rules for the transformed data.
"""

import pandera as pa
from pandera.typing import Series
from datetime import datetime

# Define the schema for crypto prices data
class CryptoSchema(pa.SchemaModel):
    """Schema for cryptocurrency price data validation."""
    
    symbol: Series[str] = pa.Field(
        description="Cryptocurrency symbol (e.g., BTC, ETH)",
        nullable=False,
        str_length={"min_value": 1, "max_value": 10}
    )
    
    price: Series[float] = pa.Field(
        description="Current price in USD",
        nullable=False,
        ge=0.0,  # Greater than or equal to 0
        le=1000000.0  # Less than or equal to 1M (reasonable upper bound)
    )
    
    volume_24h: Series[float] = pa.Field(
        description="24-hour trading volume",
        nullable=True,  # Some APIs might not provide this
        ge=0.0
    )
    
    market_cap: Series[float] = pa.Field(
        description="Market capitalization",
        nullable=True,
        ge=0.0
    )
    
    price_change_24h: Series[float] = pa.Field(
        description="24-hour price change percentage",
        nullable=True,
        ge=-100.0,  # Can't lose more than 100%
        le=1000.0   # Reasonable upper bound for gains
    )
    
    last_updated: Series[datetime] = pa.Field(
        description="Timestamp of last price update",
        nullable=False
    )
    
    class Config:
        """Schema configuration."""
        strict = True
        coerce = True
        ordered = True

# Additional validation functions
def validate_dataframe(df):
    """
    Comprehensive validation function for crypto prices dataframe.
    
    Args:
        df: pandas DataFrame to validate
        
    Returns:
        tuple: (is_valid, error_messages)
    """
    schema = CryptoSchema.to_schema()
    
    try:
        # Apply schema validation
        validated_df = schema.validate(df)
        
        # Additional business logic checks
        errors = []
        
        # Check row count
        if len(validated_df) == 0:
            errors.append("DataFrame is empty - no crypto prices found")
        
        # Check for duplicate symbols
        duplicates = validated_df['symbol'].duplicated()
        if duplicates.any():
            duplicate_symbols = validated_df[duplicates]['symbol'].tolist()
            errors.append(f"Duplicate symbols found: {duplicate_symbols}")
        
        # Check for reasonable price ranges
        if 'price' in validated_df.columns:
            zero_prices = validated_df[validated_df['price'] == 0.0]
            if len(zero_prices) > 0:
                errors.append(f"Found {len(zero_prices)} cryptocurrencies with zero price")
        
        # Check data freshness (should be within last hour)
        if 'last_updated' in validated_df.columns:
            now = datetime.utcnow()
            stale_data = validated_df[
                (now - validated_df['last_updated']).dt.total_seconds() > 3600
            ]
            if len(stale_data) > 0:
                errors.append(f"Found {len(stale_data)} records with stale data (>1 hour old)")
        
        if errors:
            return False, errors
        
        return True, []
        
    except pa.errors.SchemaError as e:
        return False, [f"Schema validation failed: {str(e)}"]
    except Exception as e:
        return False, [f"Validation error: {str(e)}"]

# Schema for raw API data (before transformation)
class RawCryptoSchema(pa.SchemaModel):
    """Schema for raw API response data."""
    
    id: Series[str] = pa.Field(nullable=False)
    symbol: Series[str] = pa.Field(nullable=False)
    name: Series[str] = pa.Field(nullable=False)
    current_price: Series[float] = pa.Field(nullable=True, ge=0.0)
    market_cap: Series[float] = pa.Field(nullable=True, ge=0.0)
    total_volume: Series[float] = pa.Field(nullable=True, ge=0.0)
    price_change_percentage_24h: Series[float] = pa.Field(nullable=True)
    last_updated: Series[str] = pa.Field(nullable=True)
    
    class Config:
        strict = False  # Allow extra columns
        coerce = True
