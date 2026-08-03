"""
Load local CSV datasets into the RAW_INVESTING bronze schema in Snowflake.

Sources:
  data/fund_etf_reference/   real, Kaggle stefanoleone992/mutual-funds-and-etfs
  data/stock_price_history/  real, Kaggle jacksoncrow/stock-market-dataset
  data/synthetic_accounts/   synthetic, from investment_data_generator.py

The two Kaggle price-history datasets are far larger than the needs
(2.6GB across ~8,000 per-ticker files, ~1.8GB of mutual fund NAV history),
so the price/NAV tables are filtered down to just the tickers present in
security_reference.csv before staging. Metadata tables (ETFs.csv,
MutualFunds.csv, symbols_valid_meta.csv) are small enough to load in full.

Prerequisite: run sql/setup_snowflake.sql in a Snowflake worksheet first —
it creates the role, database, schemas, warehouse, stage, file format, and
raw tables this script loads into.

Auth (set in .env): either
  SNOWFLAKE_PASSWORD                                     (simplest), or
  SNOWFLAKE_PRIVATE_KEY_PATH [+ SNOWFLAKE_PRIVATE_KEY_PASSPHRASE]  (key-pair)

Usage:
  python load_to_snowflake.py
  python load_to_snowflake.py --full-refresh        # force-reload real data too
  python load_to_snowflake.py --only customers accounts
"""

import argparse
import csv
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import pandas as pd
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent
DATA_DIR = PROJECT_ROOT / "data"
STAGING_DIR = DATA_DIR / "_staging"
SYNTHETIC_DIR = DATA_DIR / "synthetic_accounts"
FUND_ETF_DIR = DATA_DIR / "fund_etf_reference"
STOCK_HISTORY_DIR = DATA_DIR / "stock_price_history"

STAGE = "RAW_INVESTING.RAW_STAGE"
FILE_FORMAT = "RAW_INVESTING.RAW_CSV_FORMAT"


def load_security_universe() -> list[tuple[str, str]]:
    path = SYNTHETIC_DIR / "security_reference.csv"
    if not path.exists():
        sys.exit(f"Missing {path} — run investment_data_generator.py first.")
    with open(path, newline="") as f:
        return [(row["ticker"], row["security_type"]) for row in csv.DictReader(f)]


def filter_csv_by_symbol(src_paths, out_path: Path, symbol_col: str, tickers, chunksize=250_000) -> Path:
    """Stream-filter one or more large CSVs down to rows matching `tickers`."""
    ticker_set = set(tickers)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    wrote_header = False
    with open(out_path, "w", newline="") as out_f:
        for src in src_paths:
            for chunk in pd.read_csv(src, chunksize=chunksize, dtype=str):
                matched = chunk[chunk[symbol_col].isin(ticker_set)]
                if matched.empty:
                    continue
                matched.to_csv(out_f, index=False, header=not wrote_header)
                wrote_header = True
    if not wrote_header:
        pd.DataFrame(columns=[symbol_col]).to_csv(out_path, index=False)
    return out_path


def build_stock_etf_price_history(universe, out_path: Path) -> Path:
    """Combine the per-ticker stock/ETF CSVs for the security universe into one file."""
    frames = []
    for ticker, sec_type in universe:
        subdir = {"Stock": "stocks", "ETF": "etfs"}.get(sec_type)
        if subdir is None:
            continue
        src = STOCK_HISTORY_DIR / subdir / f"{ticker}.csv"
        if not src.exists():
            print(f"  ! no price history file for {ticker} ({src}), skipping")
            continue
        df = pd.read_csv(src, dtype=str)
        df["Ticker"] = ticker
        df["Asset_Type"] = sec_type
        frames.append(df)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    columns = ["Date", "Open", "High", "Low", "Close", "Adj Close", "Volume", "Ticker", "Asset_Type"]
    (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=columns)).to_csv(out_path, index=False)
    return out_path


@dataclass
class Dataset:
    name: str
    raw_table: str
    stage_subdir: str
    local_files: Callable[[], list[Path]]
    full_refresh_always: bool = False  # synthetic tables: small, regenerated often


def build_manifest(universe) -> list[Dataset]:
    mutual_fund_tickers = [t for t, s in universe if s == "Mutual Fund"]
    etf_tickers = [t for t, s in universe if s == "ETF"]

    def _synthetic(filename):
        return lambda: [SYNTHETIC_DIR / filename]

    return [
        Dataset(
            "etf_reference", "RAW_INVESTING.RAW_ETF_REFERENCE", "etf_reference",
            lambda: [FUND_ETF_DIR / "ETFs.csv"],
        ),
        Dataset(
            "mutual_fund_reference", "RAW_INVESTING.RAW_MUTUAL_FUND_REFERENCE", "mutual_fund_reference",
            lambda: [FUND_ETF_DIR / "MutualFunds.csv"],
        ),
        Dataset(
            "etf_prices", "RAW_INVESTING.RAW_ETF_PRICES", "etf_prices",
            lambda: [filter_csv_by_symbol(
                [FUND_ETF_DIR / "ETF prices.csv"],
                STAGING_DIR / "etf_prices_filtered.csv", "fund_symbol", etf_tickers,
            )],
        ),
        Dataset(
            "mutual_fund_prices", "RAW_INVESTING.RAW_MUTUAL_FUND_PRICES", "mutual_fund_prices",
            lambda: [filter_csv_by_symbol(
                [FUND_ETF_DIR / f"MutualFund prices - {suffix}.csv" for suffix in ("A-E", "F-K", "L-P", "Q-Z")],
                STAGING_DIR / "mutual_fund_prices_filtered.csv", "fund_symbol", mutual_fund_tickers,
            )],
        ),
        Dataset(
            "symbols_meta", "RAW_INVESTING.RAW_SYMBOLS_META", "symbols_meta",
            lambda: [STOCK_HISTORY_DIR / "symbols_valid_meta.csv"],
        ),
        Dataset(
            "stock_etf_price_history", "RAW_INVESTING.RAW_STOCK_ETF_PRICE_HISTORY", "stock_etf_price_history",
            lambda: [build_stock_etf_price_history(universe, STAGING_DIR / "stock_etf_price_history_filtered.csv")],
        ),
        Dataset("customers", "RAW_INVESTING.RAW_CUSTOMERS", "customers", _synthetic("customers.csv"), full_refresh_always=True),
        Dataset("accounts", "RAW_INVESTING.RAW_ACCOUNTS", "accounts", _synthetic("accounts.csv"), full_refresh_always=True),
        Dataset("holdings", "RAW_INVESTING.RAW_HOLDINGS", "holdings", _synthetic("holdings.csv"), full_refresh_always=True),
        Dataset("transactions", "RAW_INVESTING.RAW_TRANSACTIONS", "transactions", _synthetic("transactions.csv"), full_refresh_always=True),
        Dataset("security_reference", "RAW_INVESTING.RAW_SECURITY_REFERENCE", "security_reference", _synthetic("security_reference.csv"), full_refresh_always=True),
    ]


def get_connection():
    account = os.environ["SNOWFLAKE_ACCOUNT"]
    user = os.environ["SNOWFLAKE_USER"]
    kwargs = dict(
        account=account,
        user=user,
        role=os.environ.get("SNOWFLAKE_ROLE", "INVESTING_ANALYST_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "INVESTING_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "INVESTING_ANALYTICS_DEMO"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "RAW_INVESTING"),
    )

    private_key_path = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    password = os.environ.get("SNOWFLAKE_PASSWORD")

    if private_key_path:
        from cryptography.hazmat.primitives import serialization

        passphrase = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None
        with open(private_key_path, "rb") as key_file:
            p_key = serialization.load_pem_private_key(
                key_file.read(),
                password=passphrase.encode() if passphrase else None,
            )
        kwargs["private_key"] = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    elif password:
        kwargs["password"] = password
    else:
        sys.exit(
            "No Snowflake credentials found. Set SNOWFLAKE_PASSWORD or "
            "SNOWFLAKE_PRIVATE_KEY_PATH (+ optional SNOWFLAKE_PRIVATE_KEY_PASSPHRASE) in .env"
        )

    return snowflake.connector.connect(**kwargs)


def put_files(cur, local_files: list[Path], stage_subdir: str):
    stage_path = f"@{STAGE}/{stage_subdir}/"
    for path in local_files:
        if not path.exists():
            print(f"  ! skipping missing file {path}")
            continue
        escaped = str(path.resolve()).replace("'", "\\'")
        print(f"  PUT {path.name} -> {stage_path}")
        cur.execute(f"PUT 'file://{escaped}' {stage_path} OVERWRITE=TRUE AUTO_COMPRESS=TRUE PARALLEL=4")


def load_dataset(cur, ds: Dataset, full_refresh: bool):
    print(f"\n== {ds.name} ==")
    local_files = [p for p in ds.local_files() if p.exists()]
    if not local_files:
        print(f"  ! no local files found for {ds.name}, skipping")
        return

    put_files(cur, local_files, ds.stage_subdir)

    # Synthetic tables are small and regenerated often -> always full refresh.
    # Real tables default to incremental: Snowflake's load history skips a
    # file it has already loaded (by name+checksum), so reruns are safe/no-op
    # unless --full-refresh forces a truncate + reload.
    do_truncate = ds.full_refresh_always or full_refresh
    if do_truncate:
        cur.execute(f"TRUNCATE TABLE {ds.raw_table}")

    force_clause = "FORCE = TRUE" if do_truncate else ""
    copy_sql = (
        f"COPY INTO {ds.raw_table} "
        f"FROM @{STAGE}/{ds.stage_subdir}/ "
        f"FILE_FORMAT = (FORMAT_NAME = '{FILE_FORMAT}') "
        f"ON_ERROR = 'CONTINUE' {force_clause}"
    )
    result = cur.execute(copy_sql).fetchall()
    newly_loaded = sum(1 for r in result if r[1] == "LOADED")
    print(f"  COPY INTO {ds.raw_table}: {newly_loaded} file(s) newly loaded "
          f"({len(result)} processed; already-loaded files are skipped silently by Snowflake)")

    count = cur.execute(f"SELECT COUNT(*) FROM {ds.raw_table}").fetchone()[0]
    print(f"  {ds.raw_table} row count: {count:,}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--full-refresh", action="store_true",
                         help="Truncate + force-reload the real Kaggle datasets too (synthetic tables always full-refresh)")
    parser.add_argument("--only", nargs="*", help="Only load these dataset names")
    args = parser.parse_args()

    universe = load_security_universe()
    print(f"Security universe: {len(universe)} tickers "
          f"({sum(1 for _, s in universe if s == 'Mutual Fund')} mutual funds, "
          f"{sum(1 for _, s in universe if s == 'ETF')} ETFs, "
          f"{sum(1 for _, s in universe if s == 'Stock')} stocks)")

    manifest = build_manifest(universe)
    if args.only:
        manifest = [d for d in manifest if d.name in args.only]

    conn = get_connection()
    try:
        cur = conn.cursor()
        for ds in manifest:
            load_dataset(cur, ds, full_refresh=args.full_refresh)
    finally:
        conn.close()

    print("\nDone.")


if __name__ == "__main__":
    main()
