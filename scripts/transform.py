import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def transform_crypto_data(raw_data: list) -> list:
    """
    Transform raw CoinGecko API response into clean, structured records.
    - Selects relevant fields
    - Handles null values
    - Adds ingestion timestamp
    - Rounds numeric values
    """
    logger.info(f"Starting transformation for {len(raw_data)} records...")

    transformed = []
    ingested_at = datetime.utcnow().isoformat()

    for coin in raw_data:
        try:
            record = {
                "coin_id":              coin.get("id", "unknown"),
                "symbol":               coin.get("symbol", "").upper(),
                "name":                 coin.get("name", "unknown"),
                "current_price_usd":    round(coin.get("current_price") or 0, 4),
                "market_cap_usd":       coin.get("market_cap") or 0,
                "market_cap_rank":      coin.get("market_cap_rank") or 0,
                "total_volume_usd":     coin.get("total_volume") or 0,
                "high_24h_usd":         round(coin.get("high_24h") or 0, 4),
                "low_24h_usd":          round(coin.get("low_24h") or 0, 4),
                "price_change_24h":     round(coin.get("price_change_24h") or 0, 4),
                "price_change_pct_24h": round(coin.get("price_change_percentage_24h") or 0, 2),
                "circulating_supply":   coin.get("circulating_supply") or 0,
                "total_supply":         coin.get("total_supply") or 0,
                "ath_usd":              round(coin.get("ath") or 0, 4),
                "ath_date":             coin.get("ath_date", "")[:10] if coin.get("ath_date") else None,
                "last_updated":         coin.get("last_updated", "")[:19] if coin.get("last_updated") else None,
                "ingested_at":          ingested_at
            }
            transformed.append(record)

        except Exception as e:
            logger.warning(f"Skipping coin due to error: {e}")
            continue

    logger.info(f"Transformation complete. {len(transformed)} records ready to load.")
    return transformed


if __name__ == "__main__":
    # Quick test with mock data
    mock = [{
        "id": "bitcoin", "symbol": "btc", "name": "Bitcoin",
        "current_price": 65000, "market_cap": 1200000000000,
        "market_cap_rank": 1, "total_volume": 30000000000,
        "high_24h": 66000, "low_24h": 64000,
        "price_change_24h": 500, "price_change_percentage_24h": 0.78,
        "circulating_supply": 19000000, "total_supply": 21000000,
        "ath": 73000, "ath_date": "2024-03-14T00:00:00.000Z",
        "last_updated": "2024-03-14T12:00:00.000Z"
    }]
    result = transform_crypto_data(mock)
    print(result)
