from typing import Any, List
import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from .config import SETTINGS
from .utils import get_logger

logger = get_logger("extract")

class ExtractError(Exception):
    pass

@retry(
    reraise=True,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    retry=retry_if_exception_type((requests.RequestException,))
)
def _get(url: str, params: dict, timeout: int) -> requests.Response:
    resp = requests.get(url, params=params, timeout=timeout)
    if resp.status_code != 200:
        raise requests.RequestException(f"Bad status: {resp.status_code} - {resp.text[:200]}")
    return resp

def fetch_markets() -> List[dict[str, Any]]:
    params = {
        "vs_currency": SETTINGS.vs_currency,
        "order": SETTINGS.order,
        "per_page": SETTINGS.per_page,
        "page": SETTINGS.page,
        "price_change_percentage": "1h,24h,7d",
    }
    try:
        logger.info("Extract: requesting %s", SETTINGS.api_url)
        r = _get(SETTINGS.api_url, params, SETTINGS.timeout_sec)
        data = r.json()
        if not isinstance(data, list):
            raise ExtractError("Unexpected payload type")
        logger.info("Extract: received %d records", len(data))
        return data
    except Exception as e:
        logger.exception("Extract failed")
        raise ExtractError(str(e)) from e
