from pathlib import Path
import pandas as pd
import duckdb
from .config import SETTINGS
from .utils import get_logger

logger = get_logger("load")

def write_partitioned_parquet(df: pd.DataFrame) -> str:
    if df.empty:
        logger.warning("Load: no data to write")
        return ""

    ingestion_date = pd.Timestamp.utcnow().date().isoformat()
    out_dir = Path(SETTINGS.out_base) / f"ingestion_date={ingestion_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = (out_dir / "part-0000.parquet").as_posix()

    con = duckdb.connect()
    con.register("df_view", df)
    con.execute(f"COPY df_view TO '{out_path}' (FORMAT PARQUET);")
    con.unregister("df_view")
    con.close()

    logger.info("Load: wrote %d rows to %s", len(df), out_path)
    return out_path
