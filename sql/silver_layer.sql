/*--
• Silver layer — typed, deduplicated, conformed staging tables
• Prerequisite: sql/setup_snowflake.sql has been run, and
  load_to_snowflake.py has loaded all 11 RAW_INVESTING tables (not just
  security_reference — STG_SECURITY_MASTER and STG_PRICE_HISTORY need the
  real fund/ETF/stock data to be present).
• Each CREATE TABLE ... AS SELECT both creates and loads the table in one
  statement, so there's no separate load step to run here.
--*/

USE ROLE INVESTING_ANALYST_ROLE;
USE WAREHOUSE INVESTING_WH;
USE DATABASE INVESTING_ANALYTICS_DEMO;
USE SCHEMA SILVER_INVESTING;

-- ============================================================
-- STG_CUSTOMERS
-- ============================================================
CREATE OR REPLACE TABLE SILVER_INVESTING.STG_CUSTOMERS
COMMENT = 'One row per customer, typed and deduplicated from RAW_CUSTOMERS.'
AS
SELECT
    CUSTOMER_ID,
    TRY_TO_DATE(JOIN_DATE)  AS JOIN_DATE,
    STATE,
    RISK_TOLERANCE,
    INCOME_BAND
FROM RAW_INVESTING.RAW_CUSTOMERS
WHERE CUSTOMER_ID IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY CUSTOMER_ID ORDER BY JOIN_DATE) = 1;

ALTER TABLE SILVER_INVESTING.STG_CUSTOMERS ADD PRIMARY KEY (CUSTOMER_ID);

-- ============================================================
-- STG_ACCOUNTS
-- ============================================================
CREATE OR REPLACE TABLE SILVER_INVESTING.STG_ACCOUNTS
COMMENT = 'One row per account, typed and deduplicated from RAW_ACCOUNTS.'
AS
SELECT
    ACCOUNT_ID,
    CUSTOMER_ID,
    ACCOUNT_TYPE,
    TRY_TO_DATE(OPEN_DATE)  AS OPEN_DATE,
    CUSTODIAN
FROM RAW_INVESTING.RAW_ACCOUNTS
WHERE ACCOUNT_ID IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY ACCOUNT_ID ORDER BY OPEN_DATE) = 1;

ALTER TABLE SILVER_INVESTING.STG_ACCOUNTS ADD PRIMARY KEY (ACCOUNT_ID);
ALTER TABLE SILVER_INVESTING.STG_ACCOUNTS
    ADD FOREIGN KEY (CUSTOMER_ID) REFERENCES SILVER_INVESTING.STG_CUSTOMERS (CUSTOMER_ID);

-- ============================================================
-- STG_HOLDINGS
-- ============================================================
CREATE OR REPLACE TABLE SILVER_INVESTING.STG_HOLDINGS
COMMENT = 'Point-in-time position snapshot, typed and deduplicated from RAW_HOLDINGS.'
AS
SELECT
    ACCOUNT_ID,
    UPPER(TRIM(TICKER))         AS TICKER,
    TRY_TO_DECIMAL(SHARES, 18, 4) AS SHARES,
    TRY_TO_DATE(AS_OF_DATE)     AS AS_OF_DATE
FROM RAW_INVESTING.RAW_HOLDINGS
WHERE ACCOUNT_ID IS NOT NULL AND TICKER IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ACCOUNT_ID, TICKER, AS_OF_DATE ORDER BY SHARES DESC
) = 1;

ALTER TABLE SILVER_INVESTING.STG_HOLDINGS ADD PRIMARY KEY (ACCOUNT_ID, TICKER, AS_OF_DATE);
ALTER TABLE SILVER_INVESTING.STG_HOLDINGS
    ADD FOREIGN KEY (ACCOUNT_ID) REFERENCES SILVER_INVESTING.STG_ACCOUNTS (ACCOUNT_ID);

-- ============================================================
-- STG_TRANSACTIONS
-- ============================================================
CREATE OR REPLACE TABLE SILVER_INVESTING.STG_TRANSACTIONS
COMMENT = 'One row per transaction, typed and deduplicated from RAW_TRANSACTIONS.'
AS
SELECT
    TRANSACTION_ID,
    ACCOUNT_ID,
    UPPER(TRIM(TICKER))            AS TICKER,
    TRANSACTION_TYPE,
    TRY_TO_DECIMAL(SHARES, 18, 4)  AS SHARES,
    TRY_TO_DECIMAL(AMOUNT, 18, 2)  AS AMOUNT,
    TRY_TO_DATE(TRANSACTION_DATE)  AS TRANSACTION_DATE
FROM RAW_INVESTING.RAW_TRANSACTIONS
WHERE TRANSACTION_ID IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY TRANSACTION_ID ORDER BY TRANSACTION_DATE) = 1;

ALTER TABLE SILVER_INVESTING.STG_TRANSACTIONS ADD PRIMARY KEY (TRANSACTION_ID);
ALTER TABLE SILVER_INVESTING.STG_TRANSACTIONS
    ADD FOREIGN KEY (ACCOUNT_ID) REFERENCES SILVER_INVESTING.STG_ACCOUNTS (ACCOUNT_ID);

-- ============================================================
-- STG_SECURITY_MASTER
-- One row per ticker in the 16-security seed universe (RAW_SECURITY_REFERENCE),
-- enriched with real fund/ETF/stock metadata where a match exists.
-- Not every seed ticker has a real-data match (e.g. AGG, FDRXX, VTSAX aren't
-- in this Kaggle snapshot) — HAS_REAL_METADATA flags that, and metadata
-- columns fall back to the synthetic seed values via COALESCE so every
-- ticker still has a usable name/family/category/expense ratio.
-- ============================================================
CREATE OR REPLACE TABLE SILVER_INVESTING.STG_SECURITY_MASTER
COMMENT = 'One row per security in the seed universe, conformed from the synthetic seed plus real ETF/mutual fund/stock reference data.'
AS
WITH seed AS (
    SELECT
        UPPER(TRIM(TICKER))               AS TICKER,
        NAME                               AS SEED_NAME,
        SECURITY_TYPE,
        FUND_FAMILY                        AS SEED_FUND_FAMILY,
        CATEGORY                           AS SEED_CATEGORY,
        TRY_TO_DECIMAL(EXPENSE_RATIO, 10, 6) AS SEED_EXPENSE_RATIO
    FROM RAW_INVESTING.RAW_SECURITY_REFERENCE
    WHERE TICKER IS NOT NULL
),
etf_meta AS (
    SELECT
        UPPER(TRIM(FUND_SYMBOL))                              AS TICKER,
        FUND_LONG_NAME                                        AS SECURITY_NAME,
        FUND_FAMILY,
        FUND_CATEGORY                                         AS CATEGORY,
        EXCHANGE_NAME                                         AS EXCHANGE,
        TRY_TO_DECIMAL(FUND_ANNUAL_REPORT_NET_EXPENSE_RATIO, 10, 6) AS EXPENSE_RATIO,
        TRY_TO_DECIMAL(TOTAL_NET_ASSETS, 20, 2)               AS TOTAL_NET_ASSETS,
        TRY_TO_DATE(INCEPTION_DATE)                           AS INCEPTION_DATE,
        TRY_TO_DECIMAL(FUND_YIELD, 10, 6)                     AS FUND_YIELD,
        TRY_TO_DECIMAL(FUND_RETURN_YTD, 10, 6)                AS RETURN_YTD,
        TRY_TO_DECIMAL(FUND_RETURN_1YEAR, 10, 6)              AS RETURN_1YEAR,
        TRY_TO_DECIMAL(FUND_RETURN_3YEARS, 10, 6)             AS RETURN_3YEARS,
        TRY_TO_DECIMAL(FUND_RETURN_5YEARS, 10, 6)             AS RETURN_5YEARS,
        CAST(NULL AS NUMBER(3, 0))                            AS MORNINGSTAR_OVERALL_RATING
    FROM RAW_INVESTING.RAW_ETF_REFERENCE
    WHERE FUND_SYMBOL IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY FUND_SYMBOL ORDER BY TOTAL_NET_ASSETS DESC NULLS LAST) = 1
),
mf_meta AS (
    SELECT
        UPPER(TRIM(FUND_SYMBOL))                              AS TICKER,
        FUND_LONG_NAME                                        AS SECURITY_NAME,
        FUND_FAMILY,
        FUND_CATEGORY                                         AS CATEGORY,
        EXCHANGE_NAME                                         AS EXCHANGE,
        TRY_TO_DECIMAL(FUND_ANNUAL_REPORT_NET_EXPENSE_RATIO, 10, 6) AS EXPENSE_RATIO,
        TRY_TO_DECIMAL(TOTAL_NET_ASSETS, 20, 2)               AS TOTAL_NET_ASSETS,
        TRY_TO_DATE(INCEPTION_DATE)                           AS INCEPTION_DATE,
        TRY_TO_DECIMAL(FUND_YIELD, 10, 6)                     AS FUND_YIELD,
        TRY_TO_DECIMAL(FUND_RETURN_YTD, 10, 6)                AS RETURN_YTD,
        TRY_TO_DECIMAL(FUND_RETURN_1YEAR, 10, 6)              AS RETURN_1YEAR,
        TRY_TO_DECIMAL(FUND_RETURN_3YEARS, 10, 6)             AS RETURN_3YEARS,
        TRY_TO_DECIMAL(FUND_RETURN_5YEARS, 10, 6)             AS RETURN_5YEARS,
        TRY_TO_DECIMAL(MORNINGSTAR_OVERALL_RATING, 3, 0)      AS MORNINGSTAR_OVERALL_RATING
    FROM RAW_INVESTING.RAW_MUTUAL_FUND_REFERENCE
    WHERE FUND_SYMBOL IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY FUND_SYMBOL ORDER BY TOTAL_NET_ASSETS DESC NULLS LAST) = 1
),
fund_meta AS (
    SELECT * FROM etf_meta
    UNION ALL
    SELECT * FROM mf_meta
),
stock_meta AS (
    SELECT
        UPPER(TRIM(SYMBOL))  AS TICKER,
        SECURITY_NAME,
        LISTING_EXCHANGE
    FROM RAW_INVESTING.RAW_SYMBOLS_META
    WHERE SYMBOL IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY SYMBOL ORDER BY SYMBOL) = 1
)
SELECT
    s.TICKER,
    COALESCE(f.SECURITY_NAME, st.SECURITY_NAME, s.SEED_NAME)   AS SECURITY_NAME,
    s.SECURITY_TYPE,
    COALESCE(f.FUND_FAMILY, s.SEED_FUND_FAMILY)                AS FUND_FAMILY,
    COALESCE(f.CATEGORY, s.SEED_CATEGORY)                      AS CATEGORY,
    COALESCE(f.EXCHANGE, st.LISTING_EXCHANGE)                  AS EXCHANGE,
    COALESCE(f.EXPENSE_RATIO, s.SEED_EXPENSE_RATIO)            AS EXPENSE_RATIO,
    f.TOTAL_NET_ASSETS,
    f.INCEPTION_DATE,
    f.FUND_YIELD,
    f.RETURN_YTD,
    f.RETURN_1YEAR,
    f.RETURN_3YEARS,
    f.RETURN_5YEARS,
    f.MORNINGSTAR_OVERALL_RATING,
    (f.TICKER IS NOT NULL)                                     AS HAS_REAL_METADATA
FROM seed s
LEFT JOIN fund_meta f  ON f.TICKER = s.TICKER
LEFT JOIN stock_meta st ON st.TICKER = s.TICKER;

ALTER TABLE SILVER_INVESTING.STG_SECURITY_MASTER ADD PRIMARY KEY (TICKER);

-- Now that STG_SECURITY_MASTER exists, wire up the ticker-based FKs that
-- couldn't be added when STG_HOLDINGS / STG_TRANSACTIONS were created above.
ALTER TABLE SILVER_INVESTING.STG_HOLDINGS
    ADD FOREIGN KEY (TICKER) REFERENCES SILVER_INVESTING.STG_SECURITY_MASTER (TICKER);
ALTER TABLE SILVER_INVESTING.STG_TRANSACTIONS
    ADD FOREIGN KEY (TICKER) REFERENCES SILVER_INVESTING.STG_SECURITY_MASTER (TICKER);

-- ============================================================
-- STG_PRICE_HISTORY
-- Daily price/NAV series for the seed universe, conformed from three raw
-- sources into one grain: one row per (TICKER, PRICE_DATE). ETFs come from
-- RAW_ETF_PRICES; mutual funds' NAV_PER_SHARE is mapped into CLOSE/ADJ_CLOSE
-- (open/high/low/volume don't exist for a fund NAV); stocks come from
-- RAW_STOCK_ETF_PRICE_HISTORY filtered to ASSET_TYPE = 'Stock' only, since
-- its ETF rows would otherwise duplicate RAW_ETF_PRICES for SPY/QQQ/AGG/VXUS.
-- ============================================================
CREATE OR REPLACE TABLE SILVER_INVESTING.STG_PRICE_HISTORY
COMMENT = 'Daily price/NAV history for the seed universe, one row per (TICKER, PRICE_DATE), conformed from RAW_ETF_PRICES + RAW_MUTUAL_FUND_PRICES + RAW_STOCK_ETF_PRICE_HISTORY.'
AS
WITH unioned AS (
    SELECT
        UPPER(TRIM(FUND_SYMBOL))               AS TICKER,
        TRY_TO_DATE(PRICE_DATE)                AS PRICE_DATE,
        TRY_TO_DECIMAL(OPEN, 18, 4)             AS OPEN_PRICE,
        TRY_TO_DECIMAL(HIGH, 18, 4)             AS HIGH_PRICE,
        TRY_TO_DECIMAL(LOW, 18, 4)              AS LOW_PRICE,
        TRY_TO_DECIMAL(CLOSE, 18, 4)            AS CLOSE_PRICE,
        TRY_TO_DECIMAL(ADJ_CLOSE, 18, 4)        AS ADJ_CLOSE_PRICE,
        TRY_TO_DECIMAL(VOLUME, 20, 0)           AS VOLUME,
        'ETF'                                    AS SECURITY_TYPE,
        'fund_etf_reference:ETF prices.csv'      AS SOURCE_DATASET
    FROM RAW_INVESTING.RAW_ETF_PRICES
    WHERE FUND_SYMBOL IS NOT NULL

    UNION ALL

    SELECT
        UPPER(TRIM(FUND_SYMBOL))                        AS TICKER,
        TRY_TO_DATE(PRICE_DATE)                         AS PRICE_DATE,
        CAST(NULL AS NUMBER(18, 4))                     AS OPEN_PRICE,
        CAST(NULL AS NUMBER(18, 4))                     AS HIGH_PRICE,
        CAST(NULL AS NUMBER(18, 4))                     AS LOW_PRICE,
        TRY_TO_DECIMAL(NAV_PER_SHARE, 18, 4)            AS CLOSE_PRICE,
        TRY_TO_DECIMAL(NAV_PER_SHARE, 18, 4)            AS ADJ_CLOSE_PRICE,
        CAST(NULL AS NUMBER(20, 0))                     AS VOLUME,
        'MUTUAL_FUND'                                    AS SECURITY_TYPE,
        'fund_etf_reference:MutualFund prices'           AS SOURCE_DATASET
    FROM RAW_INVESTING.RAW_MUTUAL_FUND_PRICES
    WHERE FUND_SYMBOL IS NOT NULL

    UNION ALL

    SELECT
        UPPER(TRIM(TICKER))                     AS TICKER,
        TRY_TO_DATE(DATE)                       AS PRICE_DATE,
        TRY_TO_DECIMAL(OPEN, 18, 4)              AS OPEN_PRICE,
        TRY_TO_DECIMAL(HIGH, 18, 4)              AS HIGH_PRICE,
        TRY_TO_DECIMAL(LOW, 18, 4)               AS LOW_PRICE,
        TRY_TO_DECIMAL(CLOSE, 18, 4)             AS CLOSE_PRICE,
        TRY_TO_DECIMAL(ADJ_CLOSE, 18, 4)         AS ADJ_CLOSE_PRICE,
        TRY_TO_DECIMAL(VOLUME, 20, 0)            AS VOLUME,
        'STOCK'                                   AS SECURITY_TYPE,
        'stock_price_history:stocks'              AS SOURCE_DATASET
    FROM RAW_INVESTING.RAW_STOCK_ETF_PRICE_HISTORY
    WHERE ASSET_TYPE = 'Stock'
)
SELECT *
FROM unioned
WHERE TICKER IS NOT NULL AND PRICE_DATE IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TICKER, PRICE_DATE ORDER BY CLOSE_PRICE DESC NULLS LAST
) = 1;

ALTER TABLE SILVER_INVESTING.STG_PRICE_HISTORY ADD PRIMARY KEY (TICKER, PRICE_DATE);
ALTER TABLE SILVER_INVESTING.STG_PRICE_HISTORY
    ADD FOREIGN KEY (TICKER) REFERENCES SILVER_INVESTING.STG_SECURITY_MASTER (TICKER);

-- ============================================================
-- Sanity checks — eyeball these after running the script above
-- ============================================================
SELECT 'STG_CUSTOMERS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT FROM SILVER_INVESTING.STG_CUSTOMERS
UNION ALL
SELECT 'STG_ACCOUNTS', COUNT(*) FROM SILVER_INVESTING.STG_ACCOUNTS
UNION ALL
SELECT 'STG_HOLDINGS', COUNT(*) FROM SILVER_INVESTING.STG_HOLDINGS
UNION ALL
SELECT 'STG_TRANSACTIONS', COUNT(*) FROM SILVER_INVESTING.STG_TRANSACTIONS
UNION ALL
SELECT 'STG_SECURITY_MASTER', COUNT(*) FROM SILVER_INVESTING.STG_SECURITY_MASTER
UNION ALL
SELECT 'STG_PRICE_HISTORY', COUNT(*) FROM SILVER_INVESTING.STG_PRICE_HISTORY;

-- Which seed tickers have no real fund/ETF metadata match (expect AGG, FDRXX, VTSAX)
SELECT TICKER, SECURITY_TYPE, SECURITY_NAME
FROM SILVER_INVESTING.STG_SECURITY_MASTER
WHERE NOT HAS_REAL_METADATA;

-- Which seed tickers have no price history at all
SELECT sm.TICKER, sm.SECURITY_TYPE
FROM SILVER_INVESTING.STG_SECURITY_MASTER sm
LEFT JOIN SILVER_INVESTING.STG_PRICE_HISTORY ph ON ph.TICKER = sm.TICKER
WHERE ph.TICKER IS NULL;
