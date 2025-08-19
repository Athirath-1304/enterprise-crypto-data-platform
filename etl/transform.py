from typing import List, Tuple
import pandas as pd
from pandas import DataFrame
from dateutil import parser as dtparse
from .utils import get_logger
from .schema import validate_dataframe, RawCryptoSchema

logger = get_logger("transform")

_COLUMNS = [
    "id", "symbol", "name",
    "current_price", "market_cap", "total_volume",
    "high_24h", "low_24h",
    "price_change_percentage_24h",
    "last_updated",
]

def _safe_parse_ts(val) -> pd.Timestamp:
    try:
        return pd.Timestamp(dtparse.parse(val)).tz_convert(None)
    except Exception:
        return pd.NaT

def transform(records: List[dict]) -> DataFrame:
    if not records:
        logger.warning("Transform: empty input list")
        return pd.DataFrame(columns=_COLUMNS)

    df = pd.DataFrame.from_records(records)
    df = df.reindex(columns=_COLUMNS)

    # Validate raw data first
    try:
        raw_schema = RawCryptoSchema.to_schema()
        raw_schema.validate(df)
        logger.info("Raw data validation passed")
    except Exception as e:
        logger.error("Raw data validation failed: %s", str(e))
        raise ValueError(f"Raw data validation failed: {str(e)}")

    numeric_cols = [
        "current_price", "market_cap", "total_volume",
        "high_24h", "low_24h", "price_change_percentage_24h"
    ]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["last_updated"] = df["last_updated"].apply(_safe_parse_ts)

    before = len(df)
    df = df[df["id"].notna() & df["current_price"].notna()]
    dropped = before - len(df)
    if dropped:
        logger.info("Transform: dropped %d low-quality rows", dropped)

    # Transform to final schema
    final_df = pd.DataFrame({
        'symbol': df['symbol'],
        'price': df['current_price'],
        'volume_24h': df['total_volume'],
        'market_cap': df['market_cap'],
        'price_change_24h': df['price_change_percentage_24h'],
        'last_updated': df['last_updated']
    })

    # Validate final transformed data
    is_valid, errors = validate_dataframe(final_df)
    if not is_valid:
        error_msg = "; ".join(errors)
        logger.error("Data quality validation failed: %s", error_msg)
        raise ValueError(f"Data quality validation failed: {error_msg}")

    logger.info("Transform: %d rows, %d cols - validation passed", final_df.shape[0], final_df.shape[1])
    return final_df
