import os
from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    api_url: str = "https://api.coingecko.com/api/v3/coins/markets"
    vs_currency: str = "usd"
    per_page: int = 10
    page: int = 1
    order: str = "market_cap_desc"
    # if OUT_BASE env is set, we'll write there (e.g., s3://bucket/crypto_prices)
    out_base: str = os.getenv("OUT_BASE", "data_lake/crypto_prices")
    timeout_sec: int = 15

SETTINGS = Settings()
