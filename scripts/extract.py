import requests
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/markets"

COINS = [
    "bitcoin", "ethereum", "binancecoin",
    "solana", "cardano", "ripple",
    "dogecoin", "polkadot", "avalanche-2", "chainlink"
]

def extract_crypto_data():
    """
    Extract cryptocurrency market data from CoinGecko API.
    Returns a list of coin data dictionaries.
    """
    logger.info("Starting data extraction from CoinGecko API...")

    params = {
        "vs_currency": "usd",
        "ids": ",".join(COINS),
        "order": "market_cap_desc",
        "per_page": 10,
        "page": 1,
        "sparkline": False,
        "price_change_percentage": "24h"
    }

    try:
        response = requests.get(COINGECKO_URL, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted data for {len(data)} coins.")
        return data

    except requests.exceptions.RequestException as e:
        logger.error(f"Error extracting data: {e}")
        raise


if __name__ == "__main__":
    data = extract_crypto_data()
    for coin in data:
        print(f"{coin['name']}: ${coin['current_price']:,.2f}")
