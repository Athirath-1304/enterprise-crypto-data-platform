from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    api_url: str = "https://api.coingecko.com/api/v3/coins/markets"
    vs_currency: str = "usd"
    per_page: int = 10
    page: int = 1
    order: str = "market_cap_desc"
    out_base: str = "data_lake/crypto_prices"  # partitioned by date
    timeout_sec: int = 15

SETTINGS = Settings()
