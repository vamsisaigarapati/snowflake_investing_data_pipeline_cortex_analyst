"""
Synthetic brokerage data generator.

Real public datasets cover fund and ETF reference data (fees, category,
fund family) and historical price data, but nobody publishes real
customer, account, holdings, or transaction data for obvious privacy
reasons. This script fills that gap so the rest of the pipeline has a
believable customer and account layer to join against the real fund data.

Output (CSV, written to ./data/synthetic_accounts by default):
  customers.csv     one row per customer
  accounts.csv      one row per account, FK to customers
  holdings.csv      point in time snapshot, FK to accounts and securities
  transactions.csv  historical activity, FK to accounts and securities

Usage:
  python investment_data_generator.py --customers 500 --seed 42
"""

import argparse
import csv
import os
import random
from datetime import date, timedelta

# A small but realistic security universe spanning mutual funds, ETFs,
# and individual stocks, so account holdings look like real portfolios.
# Expense ratios and categories are approximate and for demo purposes.
SECURITY_UNIVERSE = [
    ("FXAIX", "Fidelity 500 Index Fund", "Mutual Fund", "Fidelity", "US Large Cap Equity", 0.015),
    ("FSKAX", "Fidelity Total Market Index Fund", "Mutual Fund", "Fidelity", "US Total Market Equity", 0.015),
    ("FZROX", "Fidelity ZERO Total Market Index Fund", "Mutual Fund", "Fidelity", "US Total Market Equity", 0.0),
    ("FCNTX", "Fidelity Contrafund", "Mutual Fund", "Fidelity", "US Large Cap Growth", 0.39),
    ("FXNAX", "Fidelity US Bond Index Fund", "Mutual Fund", "Fidelity", "US Bond", 0.025),
    ("FDRXX", "Fidelity Government Money Market Fund", "Mutual Fund", "Fidelity", "Money Market", 0.10),
    ("VTSAX", "Vanguard Total Stock Market Index Fund", "Mutual Fund", "Vanguard", "US Total Market Equity", 0.04),
    ("VFIAX", "Vanguard 500 Index Fund", "Mutual Fund", "Vanguard", "US Large Cap Equity", 0.04),
    ("VBTLX", "Vanguard Total Bond Market Index Fund", "Mutual Fund", "Vanguard", "US Bond", 0.05),
    ("SPY", "SPDR S&P 500 ETF Trust", "ETF", "State Street", "US Large Cap Equity", 0.0945),
    ("QQQ", "Invesco QQQ Trust", "ETF", "Invesco", "US Large Cap Growth", 0.20),
    ("AGG", "iShares Core US Aggregate Bond ETF", "ETF", "iShares", "US Bond", 0.03),
    ("VXUS", "Vanguard Total International Stock ETF", "ETF", "Vanguard", "International Equity", 0.07),
    ("AAPL", "Apple Inc", "Stock", "N/A", "US Large Cap Equity", None),
    ("MSFT", "Microsoft Corp", "Stock", "N/A", "US Large Cap Equity", None),
    ("AMZN", "Amazon.com Inc", "Stock", "N/A", "US Large Cap Growth", None),
]

ACCOUNT_TYPES = ["Individual", "Joint", "Traditional IRA", "Roth IRA", "401k"]
RISK_PROFILES = ["Conservative", "Moderate", "Aggressive"]
STATES = ["MA", "NC", "NY", "TX", "CA", "FL", "IL", "OH", "PA", "GA"]
TRANSACTION_TYPES = ["BUY", "SELL", "DIVIDEND", "CONTRIBUTION", "WITHDRAWAL"]


def random_date(start: date, end: date) -> date:
    delta_days = (end - start).days
    return start + timedelta(days=random.randint(0, delta_days))


def account_appropriate_securities(account_type: str):
    if account_type == "401k":
        pool = [s for s in SECURITY_UNIVERSE if s[2] == "Mutual Fund"]
    elif account_type in ("Traditional IRA", "Roth IRA"):
        pool = [s for s in SECURITY_UNIVERSE if s[2] in ("Mutual Fund", "ETF")]
    else:
        pool = SECURITY_UNIVERSE
    return pool


def generate(num_customers: int, seed: int, out_dir: str):
    random.seed(seed)
    os.makedirs(out_dir, exist_ok=True)

    customers = []
    accounts = []
    holdings = []
    transactions = []

    customer_id_seq = 1
    account_id_seq = 1
    txn_id_seq = 1

    today = date(2026, 8, 1)

    for _ in range(num_customers):
        cust_id = f"CUST{customer_id_seq:06d}"
        customer_id_seq += 1
        join_year = random.randint(2010, 2025)
        customers.append({
            "customer_id": cust_id,
            "join_date": date(join_year, random.randint(1, 12), random.randint(1, 28)).isoformat(),
            "state": random.choice(STATES),
            "risk_tolerance": random.choice(RISK_PROFILES),
            "income_band": random.choice(["<50k", "50k-100k", "100k-200k", "200k+"]),
        })

        num_accounts = random.choices([1, 2, 3], weights=[0.5, 0.35, 0.15])[0]
        chosen_types = random.sample(ACCOUNT_TYPES, k=min(num_accounts, len(ACCOUNT_TYPES)))

        for acct_type in chosen_types:
            acct_id = f"ACCT{account_id_seq:07d}"
            account_id_seq += 1
            open_date = random_date(date(2012, 1, 1), today)
            accounts.append({
                "account_id": acct_id,
                "customer_id": cust_id,
                "account_type": acct_type,
                "open_date": open_date.isoformat(),
                "custodian": "Fidelity",
            })

            pool = account_appropriate_securities(acct_type)
            held_securities = random.sample(pool, k=random.randint(2, min(5, len(pool))))

            for ticker, name, sec_type, family, category, expense_ratio in held_securities:
                shares = round(random.uniform(1, 500), 3)
                holdings.append({
                    "account_id": acct_id,
                    "ticker": ticker,
                    "shares": shares,
                    "as_of_date": today.isoformat(),
                })

                num_txns = random.randint(2, 8)
                for _ in range(num_txns):
                    txn_type = random.choices(
                        TRANSACTION_TYPES,
                        weights=[0.35, 0.15, 0.15, 0.30, 0.05],
                    )[0]
                    txn_shares = round(random.uniform(0.5, 50), 3)
                    txn_amount = round(txn_shares * random.uniform(20, 450), 2)
                    transactions.append({
                        "transaction_id": f"TXN{txn_id_seq:08d}",
                        "account_id": acct_id,
                        "ticker": ticker,
                        "transaction_type": txn_type,
                        "shares": txn_shares if txn_type in ("BUY", "SELL") else "",
                        "amount": txn_amount,
                        "transaction_date": random_date(open_date, today).isoformat(),
                    })
                    txn_id_seq += 1

    def write_csv(filename, rows, fieldnames):
        path = os.path.join(out_dir, filename)
        with open(path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
        print(f"Wrote {len(rows)} rows to {path}")

    write_csv("customers.csv", customers, ["customer_id", "join_date", "state", "risk_tolerance", "income_band"])
    write_csv("accounts.csv", accounts, ["account_id", "customer_id", "account_type", "open_date", "custodian"])
    write_csv("holdings.csv", holdings, ["account_id", "ticker", "shares", "as_of_date"])
    write_csv("transactions.csv", transactions, ["transaction_id", "account_id", "ticker", "transaction_type", "shares", "amount", "transaction_date"])

    # Reference table describing the security universe itself, so it can be
    # loaded as DIM_SECURITY alongside the real fund/ETF/price data.
    write_csv(
        "security_reference.csv",
        [
            {"ticker": t, "name": n, "security_type": st, "fund_family": ff, "category": c, "expense_ratio": er}
            for t, n, st, ff, c, er in SECURITY_UNIVERSE
        ],
        ["ticker", "name", "security_type", "fund_family", "category", "expense_ratio"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--customers", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=str, default="data/synthetic_accounts")
    args = parser.parse_args()
    generate(args.customers, args.seed, args.out)