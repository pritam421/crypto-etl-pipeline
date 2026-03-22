# 🚀 Crypto ETL Pipeline — Airflow + Docker + PostgreSQL

An automated end-to-end ETL pipeline that extracts live cryptocurrency market data from the CoinGecko API, transforms it, and loads it into a PostgreSQL data warehouse — fully orchestrated with Apache Airflow and containerized with Docker.

---

## 🏗️ Architecture

```
CoinGecko API
      │
      ▼
 [Extract]  ──► scripts/extract.py
      │
      ▼
 [Transform] ──► scripts/transform.py
      │           - Clean null values
      │           - Standardize fields
      │           - Add ingestion timestamp
      ▼
 [Load] ──────► scripts/load.py
      │           - Batch insert into PostgreSQL
      ▼
 PostgreSQL
 (crypto_db.crypto_prices)
      │
      ▼
 Apache Airflow DAG
 (Scheduled: @daily)
```

---

## 🛠️ Tech Stack

| Tool | Version | Purpose |
|---|---|---|
| Python | 3.10+ | Core pipeline logic |
| Apache Airflow | 2.8.1 | Pipeline orchestration |
| Docker | Latest | Containerization |
| Docker Compose | v3.8 | Multi-service management |
| PostgreSQL | 15 | Data warehouse |
| CoinGecko API | v3 | Data source (free, no key needed) |

---

## 📦 Project Structure

```
crypto-etl-pipeline/
│
├── dags/
│   └── crypto_etl_dag.py       # Airflow DAG definition
│
├── scripts/
│   ├── extract.py              # Extract from CoinGecko API
│   ├── transform.py            # Clean & transform data
│   └── load.py                 # Load into PostgreSQL
│
├── logs/                       # Airflow task logs (git ignored)
├── plugins/                    # Airflow plugins (empty)
├── init_db.sql                 # PostgreSQL DB initialization
├── docker-compose.yml          # All services definition
├── requirements.txt            # Python dependencies
├── .gitignore
└── README.md
```

---

## ⚙️ How to Run

### Prerequisites
- Docker Desktop installed and running
- Git

### Steps

**1. Clone the repository**
```bash
git clone https://github.com/pritam421/crypto-etl-pipeline.git
cd crypto-etl-pipeline
```

**2. Create logs directory**
```bash
mkdir logs plugins
```

**3. Start all services**
```bash
docker-compose up -d
```

**4. Wait ~2 minutes for initialization, then open Airflow UI**
```
http://localhost:8080
Username: admin
Password: admin
```

**5. Enable and trigger the DAG**
- Find `crypto_etl_pipeline` in the DAG list
- Toggle it ON
- Click ▶ to trigger manually or wait for daily schedule

**6. Verify data in PostgreSQL**
```bash
docker exec -it crypto_postgres psql -U airflow -d crypto_db
SELECT name, current_price_usd, price_change_pct_24h FROM crypto_prices LIMIT 10;
```

---

## 📊 Pipeline DAG

The DAG runs 3 tasks in sequence daily:

```
extract_crypto_data >> transform_crypto_data >> load_to_postgresql
```

| Task | Description |
|---|---|
| `extract_crypto_data` | Hits CoinGecko API, fetches top 10 coins by market cap |
| `transform_crypto_data` | Cleans nulls, rounds numerics, adds ingestion timestamp |
| `load_to_postgresql` | Batch inserts into crypto_prices table |

---

## 🗄️ Database Schema

```sql
CREATE TABLE crypto_prices (
    id                    SERIAL PRIMARY KEY,
    coin_id               VARCHAR(50),
    symbol                VARCHAR(20),
    name                  VARCHAR(100),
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
    ingested_at           TIMESTAMP
);
```

---

## 🔧 Configuration

All config is managed via environment variables in `docker-compose.yml`:

```yaml
POSTGRES_HOST: postgres
POSTGRES_PORT: 5432
POSTGRES_DB: crypto_db
POSTGRES_USER: airflow
POSTGRES_PASSWORD: airflow
```

---

## 📈 Sample Output

```
name          current_price_usd    price_change_pct_24h
----------    -----------------    --------------------
Bitcoin       65432.1200           +1.24%
Ethereum       3521.4500           +0.87%
BNB             412.3300           -0.43%
Solana          145.6700           +2.31%
```

---

## 🚀 Future Improvements

- [ ] Add dbt transformation layer for data modeling
- [ ] Cloud deployment on AWS (S3 + RDS + MWAA)
- [ ] Add data quality checks using Great Expectations
- [ ] Build Power BI / Metabase dashboard on top
- [ ] Add Slack/email alerting on pipeline failure

---

## 👤 Author

**Preetam Rana**
Data Engineer | Python · Airflow · Docker · PostgreSQL
[LinkedIn](https://linkedin.com/in/pritamrana-) | [Wellfound](https://wellfound.com/u/pritam-rana-3)
