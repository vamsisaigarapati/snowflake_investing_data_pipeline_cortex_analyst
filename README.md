# Snowflake Investing Analyst (Cortex Analyst demo)

## Problem statement

Build a small end-to-end data platform that mimics a brokerage's (Fidelity-style)
investing data model — customers, accounts, holdings, transactions, and market
data — then put a natural-language query layer on top of it with **Snowflake
Cortex Analyst** and a **Streamlit** chat UI. The goal is to demonstrate the
full path from raw data to a business user asking questions like *"What's the
average expense ratio of ETF holdings for Aggressive-risk customers in a Roth
IRA?"* in plain English.

Real customer account/holdings data is never public, so the project uses a
composite of real market data and a synthetic account layer:

- **Real**: fund/ETF reference data and historical price/NAV data from Kaggle
- **Synthetic**: customers, accounts, holdings, transactions — generated
  locally, referencing the real security tickers so the two layers join
  cleanly

## Architecture

```
Real: fund/ETF reference CSVs, per-ticker price history CSVs   (Kaggle)
Synthetic: customers, accounts, holdings, transactions, security reference
      |
      v
[ BRONZE — RAW_INVESTING schema ]
  One raw table per source file, columns landed as VARCHAR (typed later)
      |
      v
[ SILVER — SILVER_INVESTING schema ]
  Typed, deduplicated, conformed staging tables
      |
      v
[ GOLD — GOLD_INVESTING schema, star schema ]
  DIM_CUSTOMER, DIM_ACCOUNT, DIM_SECURITY, DIM_DATE
  FACT_HOLDINGS, FACT_TRANSACTIONS, FACT_PRICE_HISTORY
      |
      v
[ Cortex Analyst semantic model + Streamlit chat UI (app.py) ]
```

## Data sources

| Dataset | Type | Source | Notes |
|---|---|---|---|
| Fund/ETF metadata | Real | Kaggle `stefanoleone992/mutual-funds-and-etfs` | 23K+ mutual funds, 2K+ ETFs; loaded in full |
| Fund/ETF price & NAV history | Real | same as above | filtered at load time to the 16 tickers actually held |
| Stock/ETF price history | Real | Kaggle `jacksoncrow/stock-market-dataset` | ~8,000 per-ticker CSVs; filtered to the tickers in use |
| Customers, accounts, holdings, transactions, security reference | Synthetic | `investment_data_generator.py` | Fidelity-flavored account types (Individual/Joint/IRA/401k), joined to the real tickers above |

The raw price-history datasets are ~4.5GB combined but the synthetic
portfolios only ever reference 16 securities, so the loader filters the
price/NAV tables down to those tickers before staging (~4.5GB → a few MB).
Reference/metadata tables load in full since they're small and make for good
"real fund family" browsing data.

## What's been built so far

1. **`investment_data_generator.py`** — generates the synthetic layer
   (customers, accounts, holdings, transactions, security_reference) as CSVs
   into `data/synthetic_accounts/`.
2. **`notebooks/download_data_from_kaggle.ipynb`** — downloads the two real
   Kaggle datasets into `data/fund_etf_reference/` and
   `data/stock_price_history/`.
3. **`sql/setup_snowflake.sql`** — one-time Snowflake setup: role
   (`INVESTING_ANALYST_ROLE`, granted `SNOWFLAKE.CORTEX_USER` for later),
   database `INVESTING_ANALYTICS_DEMO`, three medallion schemas
   (`RAW_INVESTING` / `SILVER_INVESTING` / `GOLD_INVESTING`), warehouse
   `INVESTING_WH`, an internal stage + CSV file format, and 11 bronze
   (`RAW_*`) tables — one per source file, columns landed as `VARCHAR` since
   two of the reference tables have 140+/300 columns (typing happens in
   silver, not here).
4. **`load_to_snowflake.py`** — the loader: filters/combines the real price
   datasets down to the security universe, `PUT`s each file to the stage,
   then `COPY INTO` the matching raw table. Synthetic tables are
   truncate-and-reload every run (small, regenerated often); real tables load
   incrementally by default (Snowflake skips files it's already loaded) with
   `--full-refresh` to force a clean reload.
5. **Verified**: connection + load path work end-to-end (tested against
   `RAW_SECURITY_REFERENCE`) using Snowflake key-pair auth.
6. **`sql/silver_layer.sql`** — six `STG_*` tables: typed/deduped versions of
   the five bronze sources, plus `STG_SECURITY_MASTER` (the 16-ticker seed
   universe enriched with real ETF/mutual-fund/stock metadata, falling back
   to synthetic values where no real match exists) and `STG_PRICE_HISTORY`
   (the three price/NAV sources conformed to one row per ticker+date).
7. **`sql/gold_layer.sql`** — star schema on top of silver: `DIM_CUSTOMER`,
   `DIM_ACCOUNT`, `DIM_SECURITY`, `DIM_DATE` (generated date spine,
   1980–2030), and `FACT_TRANSACTIONS`, `FACT_PRICE_HISTORY`,
   `FACT_HOLDINGS` (holdings priced "as of" the most recent available price
   on or before each snapshot date, since the real price history mostly
   predates the synthetic snapshot date).
8. **`semantic_model/investing_semantic_model.yaml`** — Cortex Analyst
   semantic model over `GOLD_INVESTING`: 3 dimension tables + 3 fact tables
   with full descriptions/synonyms/sample values on every dimension and
   measure, 6 relationships wiring the star schema together, and 4 verified
   queries (including the exact "average expense ratio of ETF holdings for
   Aggressive-risk customers in a Roth IRA" example from the problem
   statement above).
9. **`app.py`** — external Streamlit app (not Streamlit-in-Snowflake; run it
   yourself with `streamlit run app.py`). Two tabs: a Cortex Analyst chat
   interface (streams responses over SSE from the REST API, executes the
   generated SQL, renders results as data/line/bar views) and a live
   "Explore the Data" view of every `GOLD_INVESTING` table with row counts,
   descriptions pulled from the semantic model, and sample rows. Reuses the
   same `.env` credentials as `load_to_snowflake.py` — see prerequisites below.

**Not built yet**: nothing structural — the pipeline is complete end to end,
from raw CSVs through to a working chat UI. Remaining polish is optional
(e.g. richer charts, auth hardening for a public deployment, durable
cross-session chat history).

## Raw tables (`RAW_INVESTING` schema)

| Table | Contains |
|---|---|
| `RAW_ETF_REFERENCE` | One row per ETF — category, fund family, fees, sector/return stats. Full universe (~2,000 ETFs). |
| `RAW_MUTUAL_FUND_REFERENCE` | One row per mutual fund — category, fund family, fees, manager, ratings, sector/return stats. Full universe (~23,000 funds). |
| `RAW_ETF_PRICES` | Daily OHLCV price history for ETFs, filtered to the ETF tickers actually held. |
| `RAW_MUTUAL_FUND_PRICES` | Daily NAV per share for mutual funds, filtered to the mutual fund tickers actually held. |
| `RAW_SYMBOLS_META` | Nasdaq-traded symbol reference (exchange, ETF flag, listing status) for all ~8,000 symbols. |
| `RAW_STOCK_ETF_PRICE_HISTORY` | Daily OHLCV price history for the individual stocks/ETFs held, combined from per-ticker source files with ticker + asset type added. |
| `RAW_CUSTOMERS` | One row per synthetic customer — join date, state, risk tolerance, income band. |
| `RAW_ACCOUNTS` | One row per synthetic brokerage account — type (Individual/Joint/IRA/401k), open date, customer link. |
| `RAW_HOLDINGS` | Point-in-time position snapshot — shares of a ticker held per account. |
| `RAW_TRANSACTIONS` | Historical activity per account — buys, sells, dividends, contributions, withdrawals. |
| `RAW_SECURITY_REFERENCE` | The 16-ticker seed universe (mutual funds, ETFs, stocks) used to generate holdings/transactions, with fund family/category/expense ratio. |

## Silver tables (`SILVER_INVESTING` schema)

| Table | Contains |
|---|---|
| `STG_CUSTOMERS` | Typed, deduplicated customers. |
| `STG_ACCOUNTS` | Typed, deduplicated accounts. |
| `STG_HOLDINGS` | Typed, deduplicated holdings. |
| `STG_TRANSACTIONS` | Typed, deduplicated transactions. |
| `STG_SECURITY_MASTER` | The 16-ticker seed universe enriched with real ETF/mutual-fund/stock reference metadata by ticker, falling back to synthetic seed values (name, family, category, expense ratio) where no real match exists — `HAS_REAL_METADATA` flags which. |
| `STG_PRICE_HISTORY` | Daily price/NAV history for the seed universe, conformed from three separate raw sources (ETF prices, mutual fund NAV, stock/ETF OHLCV) into one row per ticker per day. |

## Gold tables (`GOLD_INVESTING` schema) — star schema

| Table | Contains |
|---|---|
| `DIM_CUSTOMER` | One row per customer — state, risk tolerance, income band, join date, computed tenure in years. |
| `DIM_ACCOUNT` | One row per account — type, custodian, open date, computed `IS_RETIREMENT_ACCOUNT` flag. FK to `DIM_CUSTOMER`. |
| `DIM_SECURITY` | One row per security in the 16-ticker universe — name, type, fund family, category, expense ratio, returns, Morningstar rating; conformed real + synthetic-fallback metadata from `STG_SECURITY_MASTER`. |
| `DIM_DATE` | Generated calendar date spine, 1980-01-01 through 2030-12-31 — year/quarter/month/day parts, weekday name, weekend/month-end/quarter-end/year-end flags. |
| `FACT_HOLDINGS` | Point-in-time position snapshot (one row per account × ticker × as-of date) with as-of market value — each holding is priced using the most recent available price on or before its snapshot date, since real price history mostly predates the synthetic snapshot date. FKs to `DIM_ACCOUNT`, `DIM_SECURITY`, `DIM_DATE`. |
| `FACT_TRANSACTIONS` | One row per transaction (buy/sell/dividend/contribution/withdrawal) with a computed signed `NET_CASH_FLOW`. FKs to `DIM_ACCOUNT`, `DIM_SECURITY`, `DIM_DATE`. |
| `FACT_PRICE_HISTORY` | Daily price/NAV history, one row per ticker per day, straight from `STG_PRICE_HISTORY`. FKs to `DIM_SECURITY`, `DIM_DATE`. |

## Setup

```bash
uv sync                      # installs deps into .venv (kaggle, pandas, snowflake-connector-python, ...)
```

1. **Kaggle credentials** — place `~/.kaggle/kaggle.json` (or set
   `KAGGLE_USERNAME`/`KAGGLE_KEY` in `.env`), then run
   `notebooks/download_data_from_kaggle.ipynb` to populate `data/`.
2. **Generate synthetic data**:
   ```bash
   uv run python investment_data_generator.py --customers 500 --seed 42
   ```
3. **Snowflake setup** — run `sql/setup_snowflake.sql` in a Snowflake
   worksheet (replace the `GRANT ROLE ... TO USER` line with your own
   username first).
4. **Snowflake auth** — fill in `.env` (see below). Key-pair auth is
   recommended over password since Snowflake MFA blocks non-interactive
   password logins. To generate a key pair:
   ```bash
   mkdir -p keys
   openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/snowflake_rsa_key.p8 -nocrypt
   openssl rsa -in keys/snowflake_rsa_key.p8 -pubout -out keys/snowflake_rsa_key.pub
   ```
   Then register the public key on your Snowflake user (strip the
   `-----BEGIN/END PUBLIC KEY-----` lines from the `.pub` file first):
   ```sql
   ALTER USER <your_user> SET RSA_PUBLIC_KEY='<base64 public key>';
   ```
5. **Load to Snowflake**:
   ```bash
   uv run python load_to_snowflake.py               # incremental load
   uv run python load_to_snowflake.py --full-refresh # force-reload real data too
   uv run python load_to_snowflake.py --only customers accounts  # just these
   ```
6. **Build silver, then gold** — run `sql/silver_layer.sql` in a Snowflake
   worksheet (needs the full raw load from step 5, not just the synthetic
   tables), then `sql/gold_layer.sql`. Both are `CREATE TABLE ... AS SELECT`,
   so each one creates and loads its tables in a single run; each ends with
   sanity-check queries worth eyeballing.
7. **Upload the semantic model** so Cortex Analyst can use it:
   ```sql
   USE DATABASE INVESTING_ANALYTICS_DEMO;
   USE SCHEMA GOLD_INVESTING;
   CREATE STAGE IF NOT EXISTS semantic_models
       DIRECTORY = (ENABLE = TRUE)
       COMMENT = 'Stage for Cortex Analyst semantic model YAML files';
   GRANT READ ON STAGE semantic_models TO ROLE investing_analyst_role;
   ```
   then `PUT file://semantic_model/investing_semantic_model.yaml @semantic_models AUTO_COMPRESS=FALSE OVERWRITE=TRUE;`
   from a worksheet, SnowSQL, or the Snowsight stage upload UI. The `GRANT`
   is the one thing not already covered by `sql/setup_snowflake.sql`.
8. **Run the app**: `uv run streamlit run app.py`. It's an external app (not
   Streamlit-in-Snowflake) reusing the same `.env` credentials as the loader
   — no new Snowflake credentials needed. The sidebar shows connection status
   and warns if it can't see the semantic model file on the stage (usually
   means step 7 was skipped or the grant is missing).

## `.env` reference

`keys/` and `.env` are both gitignored — never commit real credentials.

```dotenv
# --- Snowflake connection (used by load_to_snowflake.py) ---
SNOWFLAKE_ACCOUNT=orgname-accountname   # from your Snowsight URL: app.snowflake.com/<org>/<account>
SNOWFLAKE_USER=your_snowflake_username  # login name, NOT a role
SNOWFLAKE_ROLE=INVESTING_ANALYST_ROLE
SNOWFLAKE_WAREHOUSE=INVESTING_WH
SNOWFLAKE_DATABASE=INVESTING_ANALYTICS_DEMO
SNOWFLAKE_SCHEMA=RAW_INVESTING

# Auth option A: password (subject to MFA prompts for interactive logins)
SNOWFLAKE_PASSWORD=

# Auth option B: key-pair (recommended; takes priority over SNOWFLAKE_PASSWORD if set)
SNOWFLAKE_PRIVATE_KEY_PATH=keys/snowflake_rsa_key.p8
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=

# --- Kaggle API (used by notebooks/download_data_from_kaggle.ipynb) ---
# Alternative to ~/.kaggle/kaggle.json
KAGGLE_USERNAME=
KAGGLE_KEY=

# --- Optional overrides, used by app.py (sensible defaults if unset) ---
SNOWFLAKE_GOLD_SCHEMA=GOLD_INVESTING
SEMANTIC_MODEL_DATABASE=INVESTING_ANALYTICS_DEMO
SEMANTIC_MODEL_SCHEMA=GOLD_INVESTING
SEMANTIC_MODEL_STAGE=semantic_models
SEMANTIC_MODEL_FILE=investing_semantic_model.yaml
```

## Repo structure

```
investment_data_generator.py         synthetic customer/account/holdings/transactions generator
load_to_snowflake.py                 filters real data, stages + COPY INTOs the RAW_INVESTING tables
app.py                                external Streamlit app: Cortex Analyst chat + data explorer
notebooks/download_data_from_kaggle.ipynb   pulls the two real Kaggle datasets into data/
sql/setup_snowflake.sql              role/db/schema/warehouse/stage/raw-table DDL (run once)
sql/silver_layer.sql                 STG_* typed/conformed staging tables (run after raw load)
sql/gold_layer.sql                   DIM_*/FACT_* star schema (run after silver_layer.sql)
semantic_model/investing_semantic_model.yaml   Cortex Analyst semantic model over GOLD_INVESTING
data/                                 gitignored — downloaded + generated CSVs live here
keys/                                 gitignored — Snowflake key-pair auth keys
```
