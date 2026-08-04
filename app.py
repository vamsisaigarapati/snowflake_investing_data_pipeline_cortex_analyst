"""
Investing Analyst — external Streamlit app (NOT Streamlit-in-Snowflake).

Run this yourself (locally, or host it wherever) with `streamlit run app.py`.
It reaches Snowflake over the network in two ways:
  1. snowflake-connector-python — for the "Explore the Data" tab and for
     executing whatever SQL Cortex Analyst generates.
  2. Snowflake's REST API (Cortex Analyst `/api/v2/cortex/analyst/message`),
     authenticated with the connector session's token, streamed over SSE.

Because it's external, every question round-trips to your Snowflake account
over HTTPS — there's no "inside Snowflake" shortcut. `client_session_keep_alive`
is set so the underlying session doesn't drop from inactivity while someone
reads a long response, and a 401 on the REST call triggers one silent
reconnect-and-retry so a stale session token doesn't surface as a user-facing
error.

Uses the same .env credentials as load_to_snowflake.py — no new Snowflake
credentials needed. The one thing to check: SNOWFLAKE_ROLE needs READ on the
stage holding the semantic model YAML, e.g.:
  GRANT READ ON STAGE investing_analytics_demo.gold_investing.semantic_models
    TO ROLE investing_analyst_role;
(the app's sidebar will warn you at startup if it can't see the file there.)

Run:
  uv run streamlit run app.py
"""

import json
import os
import re
from pathlib import Path
from typing import Any, Generator, Iterator

import pandas as pd
import requests
import snowflake.connector
import streamlit as st
import yaml
from dotenv import load_dotenv
from sseclient import SSEClient

load_dotenv()

st.set_page_config(page_title="Investing Analyst", page_icon="📈", layout="wide")

PROJECT_ROOT = Path(__file__).resolve().parent
SEMANTIC_MODEL_LOCAL_PATH = PROJECT_ROOT / "semantic_model" / "investing_semantic_model.yaml"

SNOWFLAKE_DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "INVESTING_ANALYTICS_DEMO")
GOLD_SCHEMA = os.environ.get("SNOWFLAKE_GOLD_SCHEMA", "GOLD_INVESTING")

SEMANTIC_MODEL_DATABASE = os.environ.get("SEMANTIC_MODEL_DATABASE", SNOWFLAKE_DATABASE)
SEMANTIC_MODEL_SCHEMA = os.environ.get("SEMANTIC_MODEL_SCHEMA", GOLD_SCHEMA)
SEMANTIC_MODEL_STAGE = os.environ.get("SEMANTIC_MODEL_STAGE", "semantic_models")
SEMANTIC_MODEL_FILE = os.environ.get("SEMANTIC_MODEL_FILE", "investing_semantic_model.yaml")
SEMANTIC_MODEL_STAGE_PATH = (
    f"@{SEMANTIC_MODEL_DATABASE}.{SEMANTIC_MODEL_SCHEMA}.{SEMANTIC_MODEL_STAGE}/{SEMANTIC_MODEL_FILE}"
)

GOLD_TABLES = [
    ("DIM_CUSTOMER", "One row per customer — risk tolerance, income band, state, tenure."),
    ("DIM_ACCOUNT", "One row per brokerage account — type, custodian, retirement flag."),
    ("DIM_SECURITY", "One row per security in the 16-ticker universe — real fund/ETF/stock metadata, with synthetic fallback where no real match exists."),
    ("FACT_HOLDINGS", "Point-in-time position snapshot with as-of market value."),
    ("FACT_TRANSACTIONS", "Buy/sell/dividend/contribution/withdrawal activity."),
    ("FACT_PRICE_HISTORY", "Daily price/NAV history for each security."),
]


# ------------------------------------------------------------------
# Connection
# ------------------------------------------------------------------

def build_connection_kwargs() -> dict:
    required = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER"]
    missing = [v for v in required if not os.environ.get(v)]
    if missing:
        raise RuntimeError(f"Missing required env var(s): {', '.join(missing)}. Set them in .env.")

    kwargs = dict(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        role=os.environ.get("SNOWFLAKE_ROLE", "INVESTING_ANALYST_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "INVESTING_WH"),
        database=SNOWFLAKE_DATABASE,
        schema=GOLD_SCHEMA,
        # Keep the session alive for the life of the app process rather than
        # letting it idle-timeout between chat messages — this app is meant
        # to sit open in a browser tab for a while.
        client_session_keep_alive=True,
    )

    private_key_path = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    password = os.environ.get("SNOWFLAKE_PASSWORD")

    if private_key_path:
        from cryptography.hazmat.primitives import serialization

        passphrase = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None
        key_path = Path(private_key_path)
        if not key_path.is_absolute():
            key_path = PROJECT_ROOT / key_path
        with open(key_path, "rb") as key_file:
            p_key = serialization.load_pem_private_key(
                key_file.read(), password=passphrase.encode() if passphrase else None
            )
        kwargs["private_key"] = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    elif password:
        kwargs["password"] = password
    else:
        raise RuntimeError(
            "No Snowflake credentials found. Set SNOWFLAKE_PASSWORD or "
            "SNOWFLAKE_PRIVATE_KEY_PATH (+ optional SNOWFLAKE_PRIVATE_KEY_PASSPHRASE) in .env"
        )
    return kwargs


def get_connection(force_new: bool = False) -> snowflake.connector.SnowflakeConnection:
    """One connection per browser session, cached in session_state."""
    conn = st.session_state.get("conn")
    if force_new or conn is None or conn.is_closed():
        st.session_state.conn = snowflake.connector.connect(**build_connection_kwargs())
    return st.session_state.conn


# ------------------------------------------------------------------
# Semantic model (local copy, used only to render nice descriptions in the
# Explore tab — the actual model Cortex Analyst uses is the staged copy)
# ------------------------------------------------------------------

@st.cache_data(show_spinner=False)
def load_local_semantic_model() -> dict | None:
    if not SEMANTIC_MODEL_LOCAL_PATH.exists():
        return None
    with open(SEMANTIC_MODEL_LOCAL_PATH) as f:
        return yaml.safe_load(f)


def semantic_table_info(model: dict | None, table_name: str) -> dict | None:
    if not model:
        return None
    for t in model.get("tables", []):
        if t.get("base_table", {}).get("table", "").upper() == table_name.upper():
            return t
    return None


@st.cache_data(ttl=60, show_spinner=False)
def check_semantic_model_present(_conn) -> tuple[bool, str]:
    try:
        rows = _conn.cursor().execute(f"LIST {SEMANTIC_MODEL_STAGE_PATH}").fetchall()
        return (len(rows) > 0, "")
    except Exception as e:
        return (False, str(e))


# ------------------------------------------------------------------
# Data exploration helpers
# ------------------------------------------------------------------

@st.cache_data(ttl=300, show_spinner=False)
def get_table_row_count(_conn, fq_table: str) -> int | None:
    try:
        return _conn.cursor().execute(f"SELECT COUNT(*) FROM {fq_table}").fetchone()[0]
    except Exception:
        return None


@st.cache_data(ttl=300, show_spinner=False)
def get_table_sample(_conn, fq_table: str, n: int = 5) -> pd.DataFrame:
    return pd.read_sql(f"SELECT * FROM {fq_table} LIMIT {n}", _conn)


# ------------------------------------------------------------------
# Cortex Analyst REST call + SSE streaming
# ------------------------------------------------------------------

def get_conversation_history() -> list[dict[str, Any]]:
    messages = []
    for msg in st.session_state.messages:
        role = "user" if msg["role"] == "user" else "analyst"
        text_content = "\n".join(c for c in msg["content"] if isinstance(c, str))
        messages.append({"role": role, "content": [{"type": "text", "text": text_content}]})
    return messages


def call_cortex_analyst(retry: bool = True) -> requests.Response:
    conn = get_connection()
    request_body = {
        "messages": get_conversation_history(),
        "semantic_model_file": SEMANTIC_MODEL_STAGE_PATH,
        "stream": True,
    }
    resp = requests.post(
        url=f"https://{conn.host}/api/v2/cortex/analyst/message",
        json=request_body,
        headers={
            "Authorization": f'Snowflake Token="{conn.rest.token}"',
            "Content-Type": "application/json",
        },
        stream=True,
        timeout=120,
    )
    if resp.status_code == 401 and retry:
        # Session token likely expired — reconnect once and retry.
        get_connection(force_new=True)
        return call_cortex_analyst(retry=False)
    if resp.status_code >= 400:
        raise RuntimeError(f"Cortex Analyst request failed ({resp.status_code}): {resp.text[:2000]}")
    return resp


def stream_response(events: Iterator[Any]) -> Generator[str, None, None]:
    prev_index = -1
    prev_type = ""
    prev_suggestion_index = -1
    while True:
        event = next(events, None)
        if not event:
            return
        data = json.loads(event.data)
        new_block = event.event != "message.content.delta" or data["index"] != prev_index

        if prev_type == "sql" and new_block:
            yield "\n```\n\n"

        if event.event == "message.content.delta":
            content_type = data["type"]
            if content_type == "sql":
                if new_block:
                    yield "```sql\n"
                yield data["statement_delta"]
            elif content_type == "text":
                yield data["text_delta"]
            elif content_type == "suggestions":
                if new_block:
                    yield "\nHere are some example questions you could ask:\n\n- "
                elif prev_suggestion_index != data["suggestions_delta"]["index"]:
                    yield "\n- "
                yield data["suggestions_delta"]["suggestion_delta"]
                prev_suggestion_index = data["suggestions_delta"]["index"]
            prev_index = data["index"]
            prev_type = content_type
        elif event.event == "status":
            st.session_state.status = data["status_message"]
            return
        elif event.event == "error":
            st.session_state.error = data
            return


def display_df(df: pd.DataFrame) -> None:
    if df.empty:
        st.caption("No rows returned for this query.")
        return
    if len(df.index) > 1:
        data_tab, line_tab, bar_tab = st.tabs(["Data", "Line Chart", "Bar Chart"])
        data_tab.dataframe(df, use_container_width=True)
        chart_df = df
        if len(df.columns) > 1:
            chart_df = df.set_index(df.columns[0])
        numeric_cols = chart_df.select_dtypes(include="number").columns
        with line_tab:
            if len(numeric_cols) > 0:
                st.line_chart(chart_df[numeric_cols])
            else:
                st.caption("No numeric columns to chart.")
        with bar_tab:
            if len(numeric_cols) > 0:
                st.bar_chart(chart_df[numeric_cols])
            else:
                st.caption("No numeric columns to chart.")
    else:
        st.dataframe(df, use_container_width=True)


def process_message(prompt: str) -> None:
    st.session_state.messages.append({"role": "user", "content": [prompt]})
    with st.chat_message("user"):
        st.markdown(prompt)

    accumulated_content: list[Any] = []
    with st.chat_message("assistant"):
        try:
            with st.spinner("Sending request..."):
                response = call_cortex_analyst()
        except Exception as e:
            st.error(f"Couldn't reach Cortex Analyst: {e}", icon="🚨")
            st.session_state.messages.pop()
            return

        try:
            events = SSEClient(response).events()
        except Exception as e:
            st.error(f"Couldn't read the response stream: {e}", icon="🚨")
            st.session_state.messages.pop()
            return

        while st.session_state.status.lower() != "done":
            try:
                with st.spinner(st.session_state.status):
                    written_content = st.write_stream(stream_response(events))
                    accumulated_content.append(written_content)
            except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ConnectionError) as e:
                st.error(f"Connection to Snowflake was interrupted mid-response: {e}. Please try again.", icon="🚨")
                st.session_state.messages.pop()
                return

            if st.session_state.error:
                st.error(f"Error while processing request:\n{st.session_state.error}", icon="🚨")
                accumulated_content.append(RuntimeError(str(st.session_state.error)))
                st.session_state.error = None
                st.session_state.status = "Interpreting question"
                st.session_state.messages.pop()
                return

            sql_blocks = re.findall(r"```sql\s*(.*?)\s*```", written_content, re.DOTALL | re.IGNORECASE)
            for sql_query in sql_blocks:
                with st.spinner("Executing query..."):
                    try:
                        conn = get_connection()
                        df = pd.read_sql(sql_query, conn)
                        accumulated_content.append(df)
                        display_df(df)
                    except Exception as e:
                        st.error(f"The generated SQL failed to execute: {e}", icon="🚨")
                        accumulated_content.append(e)

    st.session_state.status = "Interpreting question"
    st.session_state.messages.append({"role": "analyst", "content": accumulated_content})


def show_conversation_history() -> None:
    for message in st.session_state.messages:
        chat_role = "assistant" if message["role"] == "analyst" else "user"
        with st.chat_message(chat_role):
            for content in message["content"]:
                if isinstance(content, pd.DataFrame):
                    display_df(content)
                elif isinstance(content, Exception):
                    st.error(f"Error while processing request:\n{content}", icon="🚨")
                else:
                    st.write(content)


# ------------------------------------------------------------------
# App
# ------------------------------------------------------------------

try:
    conn = get_connection()
except Exception as e:
    st.error(
        f"Couldn't connect to Snowflake: {e}\n\n"
        f"Check SNOWFLAKE_ACCOUNT / SNOWFLAKE_USER / SNOWFLAKE_PASSWORD (or "
        f"SNOWFLAKE_PRIVATE_KEY_PATH) in .env.",
        icon="🚨",
    )
    st.stop()

local_model = load_local_semantic_model()

with st.sidebar:
    st.subheader("Connection")
    st.caption(f"Account: `{os.environ.get('SNOWFLAKE_ACCOUNT')}`")
    st.caption(f"Role: `{os.environ.get('SNOWFLAKE_ROLE', 'INVESTING_ANALYST_ROLE')}`")
    st.caption(f"Warehouse: `{os.environ.get('SNOWFLAKE_WAREHOUSE', 'INVESTING_WH')}`")
    st.caption(f"Database.Schema: `{SNOWFLAKE_DATABASE}.{GOLD_SCHEMA}`")
    st.caption(f"Semantic model: `{SEMANTIC_MODEL_STAGE_PATH}`")

    present, err = check_semantic_model_present(conn)
    if not present:
        if err:
            st.warning(
                f"Couldn't confirm the semantic model file is on the stage — this may just mean "
                f"the role needs `READ` on it:\n\n`{err[:300]}`"
            )
        else:
            st.warning(f"Semantic model file not found at `{SEMANTIC_MODEL_STAGE_PATH}` — upload it first.")
    else:
        st.success("Semantic model found on stage.")

    st.divider()
    if st.button("🔄 Reset conversation"):
        st.session_state.messages = []
        st.session_state.status = "Interpreting question"
        st.session_state.error = None
        st.rerun()

st.title("📈 Investing Analyst")
st.caption(
    "Ask questions in plain English about customers, accounts, holdings, transactions, "
    "and security prices — Cortex Analyst turns them into SQL against the GOLD_INVESTING star schema."
)

chat_tab, explore_tab = st.tabs(["💬 Ask Cortex Analyst", "🗂️ Explore the Data"])

with chat_tab:
    if "messages" not in st.session_state:
        st.session_state.messages = []
        st.session_state.status = "Interpreting question"
        st.session_state.error = None

    sample_questions = []
    if local_model:
        sample_questions = [vq["question"] for vq in local_model.get("verified_queries", [])][:4]
    if not sample_questions:
        sample_questions = [
            "What is the total portfolio market value by customer risk tolerance?",
            "Which fund families have the highest total holdings market value?",
        ]

    with st.expander("💡 Try asking...", expanded=not st.session_state.messages):
        cols = st.columns(2)
        clicked = None
        for i, q in enumerate(sample_questions):
            if cols[i % 2].button(q, key=f"sample_q_{i}", use_container_width=True):
                clicked = q

    show_conversation_history()

    user_input = st.chat_input("What would you like to know?")
    prompt = user_input or clicked
    if prompt:
        process_message(prompt=prompt)

with explore_tab:
    st.markdown(
        """
**About this data**: a composite of real market data and a synthetic account layer.
Fund/ETF metadata and price/NAV history are real (sourced from Kaggle — 23K+ mutual
funds, 2K+ ETFs, and daily stock/ETF prices), filtered down to the 16 securities this
demo's synthetic customers, accounts, holdings, and transactions actually reference.
Customer and account data is synthetically generated since real brokerage account data
is never public.
        """
    )
    st.divider()

    for table_name, fallback_desc in GOLD_TABLES:
        fq_table = f"{SNOWFLAKE_DATABASE}.{GOLD_SCHEMA}.{table_name}"
        info = semantic_table_info(local_model, table_name)
        description = info["description"] if info and info.get("description") else fallback_desc

        row_count = get_table_row_count(conn, fq_table)
        count_label = f"{row_count:,} rows" if row_count is not None else "row count unavailable"

        with st.expander(f"**{table_name}** — {count_label}"):
            st.write(description)
            if row_count == 0:
                st.info("No data loaded yet — run sql/gold_layer.sql (after silver_layer.sql) first.")

            if info:
                col_a, col_b = st.columns(2)
                dims = [d["name"] for d in info.get("dimensions", [])] + [
                    d["name"] for d in info.get("time_dimensions", [])
                ]
                measures = [m["name"] for m in info.get("measures", [])]
                if dims:
                    col_a.markdown("**Dimensions**")
                    col_a.write(", ".join(dims))
                if measures:
                    col_b.markdown("**Measures**")
                    col_b.write(", ".join(measures))

            st.markdown("**Sample rows**")
            try:
                sample_df = get_table_sample(conn, fq_table)
                st.dataframe(sample_df, use_container_width=True)
            except Exception as e:
                st.caption(f"Couldn't fetch a sample: {e}")
