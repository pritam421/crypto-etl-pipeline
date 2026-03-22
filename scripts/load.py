import psycopg2
import logging
import os
from psycopg2.extras import execute_batch

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "postgres"),
    "port":     int(os.getenv("POSTGRES_PORT", 5432)),
    "dbname":   os.getenv("POSTGRES_DB", "crypto_db"),
    "user":     os.getenv("POSTGRES_USER", "airflow"),
    "password": os.getenv("POSTGRES_PASSWORD", "airflow")
}

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS crypto_prices (
    id                    SERIAL PRIMARY KEY,
    coin_id               VARCHAR(50)   NOT NULL,
    symbol                VARCHAR(20)   NOT NULL,
    name                  VARCHAR(100)  NOT NULL,
    current_price_usd     NUMERIC(20,4),
    market_cap_usd        BIGINT,
    market_cap_rank       INTEGER,
    total_volume_usd      BIGINT,
    high_24h_usd          NUMERIC(20,4),
    low_24h_usd           NUMERIC(20,4),
    price_change_24h      NUMERIC(20,4),
    price_change_pct_24h  NUMERIC(10,2),
    circulating_supply    NUMERIC(20,2),
    total_supply          NUMERIC(20,2),
    ath_usd               NUMERIC(20,4),
    ath_date              DATE,
    last_updated          TIMESTAMP,
    ingested_at           TIMESTAMP     NOT NULL
);
"""

INSERT_SQL = """
INSERT INTO crypto_prices (
    coin_id, symbol, name, current_price_usd, market_cap_usd,
    market_cap_rank, total_volume_usd, high_24h_usd, low_24h_usd,
    price_change_24h, price_change_pct_24h, circulating_supply,
    total_supply, ath_usd, ath_date, last_updated, ingested_at
) VALUES (
    %(coin_id)s, %(symbol)s, %(name)s, %(current_price_usd)s, %(market_cap_usd)s,
    %(market_cap_rank)s, %(total_volume_usd)s, %(high_24h_usd)s, %(low_24h_usd)s,
    %(price_change_24h)s, %(price_change_pct_24h)s, %(circulating_supply)s,
    %(total_supply)s, %(ath_usd)s, %(ath_date)s, %(last_updated)s, %(ingested_at)s
);
"""


def get_connection():
    """Establish and return a PostgreSQL connection."""
    conn = psycopg2.connect(**DB_CONFIG)
    logger.info("Database connection established.")
    return conn


def create_table(conn):
    """Create the crypto_prices table if it doesn't exist."""
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
    conn.commit()
    logger.info("Table crypto_prices is ready.")


def load_data(transformed_data: list):
    """
    Load transformed records into PostgreSQL.
    Uses batch insert for efficiency.
    """
    logger.info(f"Loading {len(transformed_data)} records into PostgreSQL...")

    conn = get_connection()
    try:
        create_table(conn)
        with conn.cursor() as cur:
            execute_batch(cur, INSERT_SQL, transformed_data, page_size=100)
        conn.commit()
        logger.info(f"Successfully loaded {len(transformed_data)} records.")

    except Exception as e:
        conn.rollback()
        logger.error(f"Load failed: {e}")
        raise

    finally:
        conn.close()
        logger.info("Database connection closed.")


if __name__ == "__main__":
    print("Run this via Airflow DAG or after starting Docker services.")
