from .extract import fetch_markets
from .transform import transform
from .load import write_partitioned_parquet
from .utils import get_logger

logger = get_logger("main")

def run():
    logger.info("Job start: crypto_prices_pipeline")
    raw = fetch_markets()
    df = transform(raw)
    path = write_partitioned_parquet(df)
    logger.info("Job done: rows=%s output=%s", len(df), path)

if __name__ == "__main__":
    run()
