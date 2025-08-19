import pandas as pd
from etl.transform import transform

def test_transform_basic():
    raw = [{
        "id": "bitcoin",
        "symbol": "btc",
        "name": "Bitcoin",
        "current_price": "65000.5",
        "market_cap": "1000000",
        "total_volume": "12345",
        "high_24h": "66000",
        "low_24h": "64000",
        "price_change_percentage_24h": "1.2",
        "last_updated": "2025-08-18T12:00:00Z",
    }]
    df = transform(raw)
    assert list(df.columns) == [
        "id","symbol","name","current_price","market_cap","total_volume",
        "high_24h","low_24h","price_change_percentage_24h","last_updated"
    ]
    assert df.loc[0, "id"] == "bitcoin"
    assert pd.api.types.is_float_dtype(df["current_price"])
    assert pd.notna(df.loc[0, "last_updated"])
