from typing import List
import pandas as pd
from pandas import DataFrame
from dateutil import parser as dtparse
from .utils import get_logger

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

    logger.info("Transform: %d rows, %d cols", df.shape[0], df.shape[1])
    return df
