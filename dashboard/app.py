"""Northwind BI Dashboard.

Connects to Snowflake as REPORTER (key-pair auth). REPORTER can SELECT only from
ANALYTICS_DB.MARTS (see infra/snowflake/03_roles_rbac.sql), and this app proves it.

Each page is a 3 x 3 grid of tiles. Every chart fills a square, so each chart is as
tall as it is wide and the rows line up at any screen width.
"""
from __future__ import annotations

import os
import re
from html import escape
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import snowflake.connector
import streamlit as st
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from snowflake.connector.errors import ProgrammingError

import inspect

# Newer Streamlit takes width="stretch"; older versions take use_container_width.
def _fill(fn) -> dict:
    return {"width": "stretch"} if "width" in inspect.signature(fn).parameters else {"use_container_width": True}

FILL_CHART = _fill(st.plotly_chart)
FILL_TABLE = _fill(st.dataframe)
FILL_BUTTON = _fill(st.button)

DEFAULT_MARTS_SCHEMA = "MARTS"
TOP_N = 8
TABLE_HEIGHT = 360

# Design tokens. Mirrored in .streamlit/config.toml so Streamlit widgets match.
BG = "#09131d"
PANEL = "#0e1b28"
RAISED = "#162a3d"
LINE = "#22364b"
TEXT = "#e9f0f6"
MUTED = "#8fa3b7"
TEAL = "#3cc4b4"
GOLD = "#f2b75c"
BLUE = "#7ea9f5"
CORAL = "#ff7d6b"
GREEN = "#7bd69b"
VIOLET = "#b9a3f7"
FONT = "'IBM Plex Sans', system-ui, -apple-system, 'Segoe UI', sans-serif"
SERIES = [TEAL, GOLD, BLUE, VIOLET, GREEN, CORAL]
STATUS = {
    "At or above target": GREEN,
    "Between reorder and target": BLUE,
    "Below reorder": CORAL,
}
PLOT_CONFIG = {"displayModeBar": False, "responsive": True}


# ---------------------------------------------------------------------------
# Connection (REPORTER only). Same logic as the original app.
# ---------------------------------------------------------------------------
def _secret_or_env(key: str):
    if hasattr(st, "secrets"):
        try:
            if key in st.secrets:
                return st.secrets[key]
        except Exception:
            pass
    return os.environ.get(key)


def _load_private_key() -> bytes:
    key_path_raw = _secret_or_env("SNOWFLAKE_PRIVATE_KEY_PATH")
    if not key_path_raw:
        raise RuntimeError("SNOWFLAKE_PRIVATE_KEY_PATH is not set")
    key_path = Path(key_path_raw)
    if not key_path.is_absolute():
        key_path = Path(__file__).resolve().parent.parent / key_path
    if not key_path.exists():
        raise FileNotFoundError(f"Private key not found: {key_path}")
    with open(key_path, "rb") as fh:
        p_key = serialization.load_pem_private_key(fh.read(), password=None, backend=default_backend())
    return p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def _warehouse() -> str:
    return _secret_or_env("SNOWFLAKE_WAREHOUSE") or "TRANSFORM_WH"


def _schema_candidates() -> list[str]:
    out: list[str] = []
    for s in [_secret_or_env("SNOWFLAKE_SCHEMA"), DEFAULT_MARTS_SCHEMA, "MARTS_MARTS", "ANALYTICS", "PUBLIC"]:
        if s:
            s = str(s).strip().upper()
            if s and s not in out:
                out.append(s)
    return out


@st.cache_resource
def get_snowflake_conn():
    conn = snowflake.connector.connect(
        account=_secret_or_env("SNOWFLAKE_ACCOUNT"),
        user=_secret_or_env("SNOWFLAKE_USER"),
        private_key=_load_private_key(),
        role="REPORTER",
        warehouse=_warehouse(),
        database="ANALYTICS_DB",
        schema=DEFAULT_MARTS_SCHEMA,
    )
    try:
        conn.cursor().execute(f"USE WAREHOUSE {_warehouse()}")
    except Exception:
        pass
    return conn


def _execute(cur, sql: str) -> None:
    """Run SQL, activating the warehouse first if the session has none."""
    try:
        cur.execute(sql)
    except ProgrammingError as e:
        if "No active warehouse" not in str(e):
            raise
        cur.execute(f"USE WAREHOUSE {_warehouse()}")
        cur.execute(sql)


@st.cache_data(ttl=300, show_spinner=False)
def resolve_marts_schema() -> str:
    conn = get_snowflake_conn()
    for schema in _schema_candidates():
        cur = conn.cursor()
        try:
            _execute(cur, f"select 1 from ANALYTICS_DB.{schema}.OBT_SALES_OVERVIEW limit 1")
            return schema
        except Exception:
            continue
        finally:
            cur.close()
    # Last resort: find wherever the sales OBT actually lives.
    cur = conn.cursor()
    try:
        _execute(cur, """
            select table_schema
            from ANALYTICS_DB.information_schema.tables
            where table_catalog = 'ANALYTICS_DB' and upper(table_name) = 'OBT_SALES_OVERVIEW'
            order by case when table_schema = 'MARTS' then 0 when table_schema like '%MARTS%' then 1 else 2 end,
                     table_schema
            limit 1
        """)
        row = cur.fetchone()
        if row and row[0]:
            return str(row[0]).upper()
    except Exception:
        pass
    finally:
        cur.close()
    return DEFAULT_MARTS_SCHEMA


def run_query(sql: str) -> pd.DataFrame:
    schema = resolve_marts_schema()
    sql = sql.replace("{MARTS_SCHEMA}", f"ANALYTICS_DB.{schema}")
    cur = get_snowflake_conn().cursor()
    try:
        _execute(cur, sql)
        return cur.fetch_pandas_all()
    finally:
        cur.close()


def q(name: str) -> str:
    """Placeholder for the MARTS schema. run_query swaps in the resolved schema."""
    return "{MARTS_SCHEMA}." + name


# ---------------------------------------------------------------------------
# Data loading. Cached for 5 minutes, so filters never re-query Snowflake.
# ---------------------------------------------------------------------------
def clean_label(v):
    """Drop stray SQL fragments: "Dairy `dl_northwind`.`products`" becomes "Dairy"."""
    if not isinstance(v, str):
        return v
    return re.sub(r"\s*`.*$", "", v).strip() or v


def _numeric(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def _as_date(s: pd.Series) -> pd.Series:
    """Accept a DATE, a timestamp, a YYYYMMDD integer key, or a date string."""
    if pd.api.types.is_datetime64_any_dtype(s):
        return s
    num = pd.to_numeric(s, errors="coerce")
    if num.notna().any() and num.dropna().between(19000101, 29991231).all():
        return pd.to_datetime(num.astype("Int64").astype(str), format="%Y%m%d", errors="coerce")
    return pd.to_datetime(s, errors="coerce")


@st.cache_data(ttl=300, show_spinner="Loading sales…")
def load_sales() -> pd.DataFrame:
    df = run_query(
        f"""
        select order_year, order_month, order_number, product_name, product_category,
               customer_company, customer_country, employee_name, employee_title,
               quantity, discount, gross_amount, net_amount
        from {q("OBT_SALES_OVERVIEW")}
        """
    )
    df = _numeric(df, ["ORDER_YEAR", "ORDER_MONTH", "ORDER_NUMBER", "QUANTITY",
                       "DISCOUNT", "GROSS_AMOUNT", "NET_AMOUNT"])
    df["PRODUCT_CATEGORY"] = df["PRODUCT_CATEGORY"].map(clean_label)
    df["CUSTOMER_COUNTRY"] = df["CUSTOMER_COUNTRY"].map(clean_label)
    year = df["ORDER_YEAR"].astype("Int64").astype(str)
    month = df["ORDER_MONTH"].astype("Int64").astype(str).str.zfill(2)
    df["PERIOD"] = pd.to_datetime(year + "-" + month + "-01", errors="coerce")
    return df


@st.cache_data(ttl=300, show_spinner="Loading inventory…")
def load_inventory() -> pd.DataFrame:
    df = run_query(
        f"""
        select snapshot_date_key, product_id, product_name, product_category,
               units_in_stock, reorder_level, target_level, minimum_reorder_quantity,
               list_price, discontinued, is_below_reorder, is_at_target
        from {q("OBT_PRODUCT_INVENTORY")}
        """
    )
    df = _numeric(df, ["PRODUCT_ID", "UNITS_IN_STOCK", "REORDER_LEVEL", "TARGET_LEVEL",
                       "MINIMUM_REORDER_QUANTITY", "LIST_PRICE"])
    for col in ["DISCONTINUED", "IS_BELOW_REORDER", "IS_AT_TARGET"]:
        df[col] = df[col].fillna(False).astype(bool)
    df["PRODUCT_CATEGORY"] = df["PRODUCT_CATEGORY"].map(clean_label)
    df["SNAPSHOT"] = _as_date(df["SNAPSHOT_DATE_KEY"])
    stock = df["UNITS_IN_STOCK"].fillna(0)
    df["INVENTORY_VALUE"] = stock * df["LIST_PRICE"].fillna(0)
    df["UNITS_SHORT"] = (df["REORDER_LEVEL"].fillna(0) - stock).clip(lower=0)
    return df


# ---------------------------------------------------------------------------
# Formatting and small helpers
# ---------------------------------------------------------------------------
def money(v, full: bool = False) -> str:
    """Short dollars for KPIs and labels ($1.23M, $45.6K). Full dollars when asked."""
    if v is None or pd.isna(v):
        return "–"
    v = float(v)
    sign, a = ("-" if v < 0 else ""), abs(v)
    if full:
        return f"{sign}${a:,.0f}"
    if a >= 1e9:
        return f"{sign}${a / 1e9:,.2f}B"
    if a >= 1e6:
        return f"{sign}${a / 1e6:,.2f}M"
    if a >= 1e3:
        return f"{sign}${a / 1e3:,.1f}K"
    return f"{sign}${a:,.2f}"


def count_label(n: int, word: str) -> str:
    """'1 product', '12 products'."""
    return f"{n:,} {word}" if n == 1 else f"{n:,} {word}s"


def pct_change(now, before):
    if pd.isna(now) or pd.isna(before) or before == 0:
        return None
    return (now / before - 1) * 100


def delta_text(d):
    return None if d is None else f"{d:+.1f}% vs prior month"


def fold_small(df: pd.DataFrame, label: str, value: str, n: int) -> pd.DataFrame:
    """Keep the top n rows by value and fold the rest into one 'Other' row."""
    df = df[[label, value]].sort_values(value, ascending=False).reset_index(drop=True)
    if len(df) <= n:
        return df
    other = pd.DataFrame({label: [f"Other ({len(df) - n})"], value: [df[value].iloc[n:].sum()]})
    return pd.concat([df.iloc[:n], other], ignore_index=True)


# ---------------------------------------------------------------------------
# Chart and tile helpers
# ---------------------------------------------------------------------------
def style(fig: go.Figure, *, grid: str = "y", x_money: bool = False, y_money: bool = False,
          x_date: str | None = None, legend: bool = False, pie: bool = False) -> go.Figure:
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        colorway=SERIES,
        font=dict(family=FONT, size=12, color=MUTED),
        hoverlabel=dict(bgcolor=RAISED, bordercolor=LINE, font=dict(family=FONT, size=12, color=TEXT)),
        margin=dict(l=6, r=10, t=36 if legend else 10, b=8),
        showlegend=legend,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0,
                    font=dict(size=11, color=MUTED), bgcolor="rgba(0,0,0,0)"),
        bargap=0.3,
        autosize=True,
    )
    if pie:
        return fig
    axis = dict(zeroline=False, showline=False, ticks="", tickfont=dict(size=11),
                automargin=True, title_text="")
    fig.update_xaxes(**axis, showgrid=grid in ("x", "both"), gridcolor=LINE, griddash="dot")
    fig.update_yaxes(**axis, showgrid=grid in ("y", "both"), gridcolor=LINE, griddash="dot")
    if x_money:
        fig.update_xaxes(tickprefix="$", tickformat="~s")
    if y_money:
        fig.update_yaxes(tickprefix="$", tickformat="~s")
    if x_date:
        fig.update_xaxes(tickformat=x_date)
    return fig


def hbar(labels, values, colors, *, text=None, hover="%{y}<br>%{x:$,.0f}",
         custom=None, as_money: bool = True) -> go.Figure:
    """Horizontal ranking bars. Pass labels smallest first so the largest sits on top."""
    labels = list(labels)
    values = [float(v) for v in values]
    fig = go.Figure(go.Bar(
        y=labels, x=values, orientation="h",
        marker=dict(color=colors, line=dict(width=0)),
        text=text or [money(v) for v in values],
        textposition="outside", cliponaxis=False,
        textfont=dict(color=TEXT, size=12),
        customdata=custom,
        hovertemplate=hover + "<extra></extra>",
    ))
    top = max(values) if values else 0.0
    fig.update_xaxes(range=[0, (top * 1.28) or 1.0])
    return style(fig, grid="x", x_money=as_money)


def tile(title: str, sub: str | None = None) -> None:
    sub_html = f"<div class='tile-sub'>{escape(sub)}</div>" if sub else ""
    st.markdown(f"<div class='tile-title'>{escape(title)}</div>{sub_html}", unsafe_allow_html=True)


def chart(fig: go.Figure, title: str, sub: str | None = None) -> None:
    tile(title, sub)
    st.plotly_chart(fig, config=PLOT_CONFIG, **FILL_CHART)


def section(title: str, sub: str | None = None) -> None:
    sub_html = f"<div class='section-sub'>{escape(sub)}</div>" if sub else ""
    st.markdown(
        f"<div class='section'><div class='section-title'>{escape(title)}</div>{sub_html}</div>",
        unsafe_allow_html=True,
    )


def stat_card(title: str, sub: str | None, rows: list[tuple[str, str, str]]) -> None:
    """Label, value and optional note rows, sized as a square tile."""
    tile(title, sub)
    items = []
    for label, value, note in rows:
        note_html = f"<div class='hl-n'>{escape(note)}</div>" if note else ""
        items.append(
            "<div class='hl-row'>"
            f"<div class='hl-k'>{escape(label)}</div>"
            f"<div class='hl-body'><div class='hl-v'>{escape(value)}</div>{note_html}</div>"
            "</div>"
        )
    st.markdown("<div class='tile-square'>" + "".join(items) + "</div>", unsafe_allow_html=True)


def export_table(df: pd.DataFrame, name: str, config: dict | None = None,
                 show: list[str] | None = None) -> None:
    """Show a table sized to its rows, with a CSV of every column in df."""
    view = df[show] if show else df
    cfg = {k: v for k, v in (config or {}).items() if show is None or k in show}
    height = min(TABLE_HEIGHT, 38 * (len(view) + 1) + 6)
    st.dataframe(view, hide_index=True, height=height, column_config=cfg or None, **FILL_TABLE)
    st.download_button(
        f"Download {name} (CSV)",
        df.to_csv(index=False),
        file_name=f"northwind_{name.replace(' ', '_')}.csv",
        mime="text/csv",
        key=f"dl_{name}",
    )


# ---------------------------------------------------------------------------
# Page 1: Sales overview
# ---------------------------------------------------------------------------
def sales_page() -> None:
    raw = load_sales()
    if raw.empty:
        st.info("OBT_SALES_OVERVIEW returned no rows.")
        return

    years = sorted(raw["ORDER_YEAR"].dropna().astype(int).unique().tolist())
    cats = sorted(raw["PRODUCT_CATEGORY"].dropna().unique().tolist())
    countries = sorted(raw["CUSTOMER_COUNTRY"].dropna().unique().tolist())

    f1, f2, f3 = st.columns(3, gap="large")
    sel_years = f1.multiselect("Year", years, default=years, key="sales_years")
    sel_cats = f2.multiselect("Product category", cats, default=cats, key="sales_cats")
    sel_countries = f3.multiselect("Customer country", countries, default=countries, key="sales_countries")

    df = raw[raw["ORDER_YEAR"].isin(sel_years)
             & raw["PRODUCT_CATEGORY"].isin(sel_cats)
             & raw["CUSTOMER_COUNTRY"].isin(sel_countries)]
    monthly = (
        df.dropna(subset=["PERIOD"])
        .groupby("PERIOD", as_index=False)
        .agg(net=("NET_AMOUNT", "sum"), orders=("ORDER_NUMBER", "nunique"))
        .sort_values("PERIOD")
    )
    if df.empty or monthly.empty:
        st.info("No sales match these filters. Pick at least one year, category and country.")
        return

    total_net = float(df["NET_AMOUNT"].sum())
    n_orders = int(df["ORDER_NUMBER"].nunique())
    units = float(df["QUANTITY"].sum())
    n_customers = int(df["CUSTOMER_COMPANY"].nunique())
    aov = total_net / n_orders if n_orders else 0.0

    d_net = d_orders = d_aov = None
    if len(monthly) >= 2:
        last, prev = monthly.iloc[-1], monthly.iloc[-2]
        d_net = pct_change(last["net"], prev["net"])
        d_orders = pct_change(last["orders"], prev["orders"])
        d_aov = pct_change(last["net"] / last["orders"], prev["net"] / prev["orders"])

    k1, k2, k3, k4, k5 = st.columns(5, gap="medium")
    k1.metric("Net sales", money(total_net), delta_text(d_net))
    k2.metric("Orders", f"{n_orders:,}", delta_text(d_orders))
    k3.metric("Avg order value", money(aov), delta_text(d_aov))
    k4.metric("Units sold", f"{units:,.0f}")
    k5.metric("Active customers", f"{n_customers:,}")

    # Row 1: trend, volume and mix
    section("Performance over time", "Monthly sales, order volume and category mix")
    c1, c2, c3 = st.columns(3, gap="large")
    with c1:
        fig = go.Figure(go.Scatter(
            x=monthly["PERIOD"], y=monthly["net"], mode="lines+markers",
            line=dict(color=TEAL, width=2.5), marker=dict(size=6, color=TEAL),
            fill="tozeroy", fillcolor="rgba(60,196,180,0.12)",
            hovertemplate="%{x|%b %Y}<br>%{y:$,.0f}<extra></extra>",
        ))
        last_pt = monthly.iloc[-1]
        fig.add_annotation(x=last_pt["PERIOD"], y=last_pt["net"], text=money(last_pt["net"]),
                           showarrow=False, yshift=14, xanchor="right",
                           font=dict(color=TEXT, size=12))
        span = f"{monthly['PERIOD'].min():%b %Y} to {monthly['PERIOD'].max():%b %Y}"
        chart(style(fig, grid="y", y_money=True, x_date="%b %y"), "Monthly net sales", span)
    with c2:
        fig = go.Figure(go.Bar(
            x=monthly["PERIOD"], y=monthly["orders"],
            marker=dict(color=GOLD, line=dict(width=0)),
            hovertemplate="%{x|%b %Y}<br>%{y:,} orders<extra></extra>",
        ))
        chart(style(fig, grid="y", x_date="%b %y"), "Orders per month", "Unique order numbers")
    with c3:
        cat = df.groupby("PRODUCT_CATEGORY", as_index=False)["NET_AMOUNT"].sum()
        cat = cat.rename(columns={"NET_AMOUNT": "net"})
        n_cats = len(cat)
        cat = fold_small(cat, "PRODUCT_CATEGORY", "net", 7).sort_values("net")
        share = cat["net"] / (cat["net"].sum() or 1)
        colors = [MUTED if str(name).startswith("Other") else TEAL for name in cat["PRODUCT_CATEGORY"]]
        fig = hbar(cat["PRODUCT_CATEGORY"], cat["net"], colors, text=[f"{s:.0%}" for s in share])
        chart(fig, "Revenue by category", f"{count_label(n_cats, 'category')}, share of net sales")

    # Row 2: what sells
    section("What sells", "Top products, customers and countries by net sales")
    d1, d2, d3 = st.columns(3, gap="large")
    with d1:
        prod = df.groupby("PRODUCT_NAME")["NET_AMOUNT"].sum().nlargest(TOP_N).sort_values()
        chart(hbar(prod.index, prod.values, TEAL), "Top products", f"Top {len(prod)} by net sales")
    with d2:
        cust = (df.groupby(["CUSTOMER_COMPANY", "CUSTOMER_COUNTRY"])["NET_AMOUNT"].sum()
                .reset_index().nlargest(TOP_N, "NET_AMOUNT").sort_values("NET_AMOUNT"))
        fig = hbar(cust["CUSTOMER_COMPANY"], cust["NET_AMOUNT"], TEAL,
                   custom=cust["CUSTOMER_COUNTRY"], hover="%{y}<br>%{customdata}<br>%{x:$,.0f}")
        chart(fig, "Top customers", f"Top {len(cust)} by net sales. Hover for country")
    with d3:
        ctry = df.groupby("CUSTOMER_COUNTRY")["NET_AMOUNT"].sum().nlargest(10).sort_values()
        shares = ctry.values / (total_net or 1)
        fig = hbar(ctry.index, ctry.values, TEAL, custom=shares,
                   hover="%{y}<br>%{x:$,.0f}<br>%{customdata:.0%} of net sales")
        chart(fig, "Sales by country", f"Top {len(ctry)} countries")

    # Row 3: team, pricing and headline numbers
    section("Team and pricing", "Sales reps, the effect of discounts, and headline numbers")
    e1, e2, e3 = st.columns(3, gap="large")
    with e1:
        reps = (df.groupby("EMPLOYEE_NAME")
                .agg(net=("NET_AMOUNT", "sum"), orders=("ORDER_NUMBER", "nunique"))
                .nlargest(TOP_N, "net").sort_values("net"))
        fig = hbar(reps.index, reps["net"], TEAL, custom=reps["orders"],
                   hover="%{y}<br>%{x:$,.0f}<br>%{customdata:,} orders")
        chart(fig, "Sales reps", f"Top {len(reps)} by net sales")
    with e2:
        disc = (df.assign(disc_pct=(df["DISCOUNT"].fillna(0) * 100).round(0))
                .groupby("disc_pct")
                .agg(lines=("NET_AMOUNT", "size"), avg_net=("NET_AMOUNT", "mean"))
                .reset_index())
        sizes = (10 + 26 * disc["lines"] / max(disc["lines"].max(), 1)).tolist()
        fig = go.Figure(go.Scatter(
            x=disc["disc_pct"], y=disc["avg_net"], mode="markers",
            marker=dict(size=sizes, color=GOLD, opacity=0.85, line=dict(width=0)),
            customdata=disc["lines"],
            hovertemplate="%{x:.0f}% discount<br>%{y:$,.0f} average per line"
                          "<br>%{customdata:,} lines<extra></extra>",
        ))
        fig = style(fig, grid="both", y_money=True)
        fig.update_xaxes(ticksuffix="%")
        chart(fig, "Discount and price per line", "Bubble size shows how many lines")
    with e3:
        prod_rank = df.groupby("PRODUCT_NAME")["NET_AMOUNT"].sum().sort_values(ascending=False)
        cust_rank = df.groupby("CUSTOMER_COMPANY")["NET_AMOUNT"].sum().sort_values(ascending=False)
        rep_rank = df.groupby("EMPLOYEE_NAME")["NET_AMOUNT"].sum().sort_values(ascending=False)
        ctry_rank = df.groupby("CUSTOMER_COUNTRY")["NET_AMOUNT"].sum().sort_values(ascending=False)
        best = monthly.loc[monthly["net"].idxmax()]
        top5_share = cust_rank.head(5).sum() / (total_net or 1)
        discounted = (df["DISCOUNT"].fillna(0) > 0).mean()
        rows = [
            ("Best month", f"{best['PERIOD']:%b %Y}", money(best["net"])),
            ("Top product", prod_rank.index[0], money(prod_rank.iloc[0])),
            ("Top customer", cust_rank.index[0], money(cust_rank.iloc[0])),
            ("Top sales rep", rep_rank.index[0], money(rep_rank.iloc[0])),
            ("Top country", ctry_rank.index[0], f"{ctry_rank.iloc[0] / (total_net or 1):.0%} of net sales"),
            ("Top 5 customers", f"{top5_share:.0%}", "share of net sales"),
            ("Discounted lines", f"{discounted:.0%}", "share of order lines"),
        ]
        stat_card("Highlights", "Leaders in this view", rows)

    with st.expander("Detail tables and downloads"):
        t1, t2, t3 = st.tabs(["Products", "Customers", "Sales reps"])
        with t1:
            tbl = (df.groupby(["PRODUCT_NAME", "PRODUCT_CATEGORY"], as_index=False)
                   .agg(**{"Net sales": ("NET_AMOUNT", "sum"), "Units": ("QUANTITY", "sum")})
                   .rename(columns={"PRODUCT_NAME": "Product", "PRODUCT_CATEGORY": "Category"})
                   .sort_values("Net sales", ascending=False))
            export_table(tbl, "products", {
                "Net sales": st.column_config.NumberColumn(format="$%d"),
                "Units": st.column_config.NumberColumn(format="%d"),
            })
        with t2:
            tbl = (df.groupby(["CUSTOMER_COMPANY", "CUSTOMER_COUNTRY"], as_index=False)
                   .agg(**{"Net sales": ("NET_AMOUNT", "sum"), "Orders": ("ORDER_NUMBER", "nunique")})
                   .rename(columns={"CUSTOMER_COMPANY": "Customer", "CUSTOMER_COUNTRY": "Country"})
                   .sort_values("Net sales", ascending=False))
            export_table(tbl, "customers", {
                "Net sales": st.column_config.NumberColumn(format="$%d"),
                "Orders": st.column_config.NumberColumn(format="%d"),
            })
        with t3:
            tbl = (df.groupby("EMPLOYEE_NAME", as_index=False)
                   .agg(**{"Net sales": ("NET_AMOUNT", "sum"), "Orders": ("ORDER_NUMBER", "nunique")})
                   .rename(columns={"EMPLOYEE_NAME": "Sales rep"})
                   .sort_values("Net sales", ascending=False))
            export_table(tbl, "sales reps", {
                "Net sales": st.column_config.NumberColumn(format="$%d"),
                "Orders": st.column_config.NumberColumn(format="%d"),
            })


# ---------------------------------------------------------------------------
# Page 2: Product inventory
# ---------------------------------------------------------------------------
def inventory_page() -> None:
    raw = load_inventory()
    if raw.empty:
        st.info("OBT_PRODUCT_INVENTORY returned no rows.")
        return

    cats = sorted(raw["PRODUCT_CATEGORY"].dropna().unique().tolist())
    f1, f2 = st.columns([3, 1], gap="large")
    sel_cats = f1.multiselect("Product category", cats, default=cats, key="inv_cats")
    show_disc = f2.toggle("Include discontinued", value=True, key="inv_disc")

    inv = raw[raw["PRODUCT_CATEGORY"].isin(sel_cats)]
    if not show_disc:
        inv = inv[~inv["DISCONTINUED"]]
    latest = inv["SNAPSHOT"].max() if not inv.empty else pd.NaT
    cur = inv[inv["SNAPSHOT"] == latest].copy()
    if cur.empty:
        st.info("No products match these filters.")
        return

    cur["STATUS"] = "Between reorder and target"
    cur.loc[cur["IS_AT_TARGET"], "STATUS"] = "At or above target"
    cur.loc[cur["IS_BELOW_REORDER"], "STATUS"] = "Below reorder"
    ratio = (cur["UNITS_IN_STOCK"] / cur["REORDER_LEVEL"]).clip(0, 1)
    cur["COVER"] = ratio.where(cur["REORDER_LEVEL"] > 0, 1.0).fillna(0.0)

    below = cur[cur["IS_BELOW_REORDER"]]
    at_target = cur[cur["IS_AT_TARGET"]]
    disc_items = cur[cur["DISCONTINUED"]]
    n = len(cur)

    k1, k2, k3, k4, k5 = st.columns(5, gap="medium")
    k1.metric("Inventory value", money(cur["INVENTORY_VALUE"].sum()))
    k2.metric("Products tracked", f"{n:,}")
    k3.metric("Below reorder", f"{len(below):,}", f"{len(below) / n:.0%} of products",
              delta_color="inverse")
    k4.metric("Value below reorder", money(below["INVENTORY_VALUE"].sum()))
    k5.metric("At or above target", f"{len(at_target):,}")

    # Row 1: what needs action
    section("Needs attention", "Products at or below their reorder level")
    a1, a2, a3 = st.columns(3, gap="large")
    with a1:
        tile("Reorder list", f"{count_label(len(below), 'product')}, biggest shortfall first")
        if below.empty:
            st.success("Nothing is below its reorder level.")
        else:
            t = below.sort_values(["UNITS_SHORT", "INVENTORY_VALUE"], ascending=[False, False])
            table = pd.DataFrame({
                "Product": t["PRODUCT_NAME"].values,
                "Category": t["PRODUCT_CATEGORY"].values,
                "In stock": t["UNITS_IN_STOCK"].values,
                "Reorder at": t["REORDER_LEVEL"].values,
                "Units short": t["UNITS_SHORT"].values,
                "Stock vs reorder": t["COVER"].values,
                "Min order": t["MINIMUM_REORDER_QUANTITY"].values,
            })
            export_table(table, "reorder list", {
                "In stock": st.column_config.NumberColumn(format="%d"),
                "Reorder at": st.column_config.NumberColumn(format="%d"),
                "Units short": st.column_config.NumberColumn(format="%d"),
                "Min order": st.column_config.NumberColumn(format="%d"),
            }, show=["Product", "In stock", "Reorder at", "Units short"])
    with a2:
        counts = cur["STATUS"].value_counts().reindex(list(STATUS), fill_value=0)
        fig = go.Figure(go.Pie(
            labels=list(counts.index), values=[int(v) for v in counts.values],
            hole=0.7, sort=False,
            marker=dict(colors=[STATUS[s] for s in counts.index], line=dict(color=PANEL, width=3)),
            textinfo="none",
            hovertemplate="%{label}<br>%{value} products (%{percent})<extra></extra>",
        ))
        fig.add_annotation(x=0.5, y=0.5, xref="paper", yref="paper", showarrow=False,
                           text=f"<b>{n:,}</b><br>products", font=dict(size=20, color=TEXT, family=FONT))
        chart(style(fig, pie=True, legend=True), "Stock health", "Products by status")
    with a3:
        fig = go.Figure()
        for label, color in STATUS.items():
            part = cur[cur["STATUS"] == label]
            fig.add_trace(go.Scatter(
                x=part["REORDER_LEVEL"], y=part["UNITS_IN_STOCK"], mode="markers", name=label,
                marker=dict(color=color, size=9, opacity=0.85, line=dict(width=0)),
                text=part["PRODUCT_NAME"],
                hovertemplate="%{text}<br>In stock %{y:,.0f}, reorder at %{x:,.0f}<extra></extra>",
            ))
        top = max(v for v in [cur["REORDER_LEVEL"].max(), cur["UNITS_IN_STOCK"].max(), 1.0] if pd.notna(v))
        fig.add_shape(type="line", x0=0, y0=0, x1=top, y1=top,
                      line=dict(color=MUTED, width=1, dash="dot"))
        fig = style(fig, grid="both", legend=True)
        fig.update_xaxes(title_text="Reorder level")
        fig.update_yaxes(title_text="Units in stock")
        chart(fig, "Stock against reorder level", "Points below the dotted line need reordering")

    # Row 2: where the value sits
    section("Where the value sits", "Inventory value at list price")
    b1, b2, b3 = st.columns(3, gap="large")
    cat_val = cur.groupby("PRODUCT_CATEGORY")["INVENTORY_VALUE"].sum().sort_values()
    with b1:
        chart(hbar(cat_val.index, cat_val.values, TEAL), "Value by category", count_label(len(cat_val), "category"))
    with b2:
        top_items = cur.nlargest(TOP_N, "INVENTORY_VALUE").sort_values("INVENTORY_VALUE")
        chart(hbar(top_items["PRODUCT_NAME"], top_items["INVENTORY_VALUE"],
                   [STATUS[s] for s in top_items["STATUS"]]),
              "Top products by value", "Color shows stock status")
    with b3:
        by_status = cur.groupby("STATUS")["INVENTORY_VALUE"].sum().reindex(list(STATUS), fill_value=0)
        chart(hbar(by_status.index, by_status.values, [STATUS[s] for s in by_status.index]),
              "Value by stock status", "Where the money is tied up")

    # Row 3: trend, shortfalls and summary
    section("Trend and summary")
    c1, c2, c3 = st.columns(3, gap="large")
    snaps = (inv.dropna(subset=["SNAPSHOT"])
             .groupby("SNAPSHOT", as_index=False)["INVENTORY_VALUE"].sum()
             .sort_values("SNAPSHOT"))
    with c1:
        if len(snaps) > 1:
            fig = go.Figure(go.Scatter(
                x=snaps["SNAPSHOT"], y=snaps["INVENTORY_VALUE"], mode="lines+markers",
                line=dict(color=TEAL, width=2.5), marker=dict(size=6, color=TEAL),
                fill="tozeroy", fillcolor="rgba(60,196,180,0.12)",
                hovertemplate="%{x|%b %d, %Y}<br>%{y:$,.0f}<extra></extra>",
            ))
            chart(style(fig, grid="y", y_money=True, x_date="%b %d"),
                  "Inventory value over time", f"{len(snaps)} snapshots")
        else:
            units = cur.pivot_table(index="PRODUCT_CATEGORY", columns="STATUS",
                                    values="UNITS_IN_STOCK", aggfunc="sum", fill_value=0)
            units = units.reindex(columns=list(STATUS), fill_value=0)
            fig = go.Figure()
            for label, color in STATUS.items():
                fig.add_trace(go.Bar(
                    y=units.index, x=units[label], orientation="h", name=label,
                    marker=dict(color=color, line=dict(width=0)),
                    hovertemplate="%{y}<br>%{x:,.0f} units<extra></extra>",
                ))
            fig.update_layout(barmode="stack")
            chart(style(fig, grid="x", legend=True), "Units in stock by category", "Stacked by stock status")
    with c2:
        if below.empty:
            tile("Largest shortfalls", "Units below reorder level")
            st.success("No shortfalls right now.")
        else:
            short = below.nlargest(TOP_N, "UNITS_SHORT").sort_values("UNITS_SHORT")
            fig = hbar(short["PRODUCT_NAME"], short["UNITS_SHORT"], CORAL,
                       text=[f"{v:,.0f} units" for v in short["UNITS_SHORT"]],
                       hover="%{y}<br>%{x:,.0f} units short", as_money=False)
            chart(fig, "Largest shortfalls", "Units below reorder level")
    with c3:
        top_cat = cat_val.index[-1] if len(cat_val) else "None"
        top_cat_value = cat_val.iloc[-1] if len(cat_val) else 0.0
        if below.empty:
            gap_name, gap_note = "None", "Nothing below reorder"
            risk_name, risk_note = "None", ""
        else:
            g = below.nlargest(1, "UNITS_SHORT").iloc[0]
            r = below.nlargest(1, "INVENTORY_VALUE").iloc[0]
            gap_name, gap_note = g["PRODUCT_NAME"], f"{g['UNITS_SHORT']:,.0f} units short"
            risk_name, risk_note = r["PRODUCT_NAME"], money(r["INVENTORY_VALUE"])
        rows = [
            ("Snapshot", f"{latest:%b %d, %Y}", f"{count_label(n, 'product')} tracked"),
            ("Top category by value", top_cat, money(top_cat_value)),
            ("Biggest shortfall", gap_name, gap_note),
            ("Most value at risk", risk_name, risk_note),
            ("Discontinued", count_label(len(disc_items), "product"),
             f"{money(disc_items['INVENTORY_VALUE'].sum())} on hand"),
        ]
        stat_card("Summary", "Key numbers for this view", rows)

    with st.expander("All products in this snapshot"):
        full = pd.DataFrame({
            "Product": cur["PRODUCT_NAME"].values,
            "Category": cur["PRODUCT_CATEGORY"].values,
            "Status": cur["STATUS"].values,
            "In stock": cur["UNITS_IN_STOCK"].values,
            "Reorder at": cur["REORDER_LEVEL"].values,
            "Target": cur["TARGET_LEVEL"].values,
            "List price": cur["LIST_PRICE"].values,
            "Inventory value": cur["INVENTORY_VALUE"].values,
            "Discontinued": cur["DISCONTINUED"].values,
        }).sort_values("Inventory value", ascending=False)
        export_table(full, "all products", {
            "In stock": st.column_config.NumberColumn(format="%d"),
            "Reorder at": st.column_config.NumberColumn(format="%d"),
            "Target": st.column_config.NumberColumn(format="%d"),
            "List price": st.column_config.NumberColumn(format="$%.2f"),
            "Inventory value": st.column_config.NumberColumn(format="$%d"),
        })


# ---------------------------------------------------------------------------
# Header, sidebar and error help
# ---------------------------------------------------------------------------
def header() -> None:
    sales_max = load_sales()["PERIOD"].max()
    stock_day = load_inventory()["SNAPSHOT"].max()
    pills = []
    if pd.notna(sales_max):
        pills.append(f"Sales through {sales_max:%b %Y}")
    if pd.notna(stock_day):
        pills.append(f"Stock as of {stock_day:%b %d, %Y}")
    pills.append("Read as REPORTER")
    pill_html = "".join(f"<span class='nw-pill'>{escape(p)}</span>" for p in pills)
    st.markdown(
        "<div class='nw-head'>"
        "<div><div class='nw-title'>Northwind</div>"
        "<div class='nw-sub'>Sales and inventory from curated MARTS views</div></div>"
        f"<div class='nw-pills'>{pill_html}</div>"
        "</div>",
        unsafe_allow_html=True,
    )


def rbac_proof() -> tuple[bool, str]:
    """Prove REPORTER cannot read outside ANALYTICS_DB.MARTS."""
    try:
        run_query("select 1 from RAW_DB.NORTHWIND.ORDERS limit 1")
        return False, "REPORTER could read RAW_DB.NORTHWIND.ORDERS (unexpected)."
    except Exception as e:
        return True, str(e).split("\n")[0]


def sidebar() -> None:
    with st.sidebar:
        st.markdown("### Connection")
        st.markdown(
            f"Role `REPORTER`  \nWarehouse `{_warehouse()}`  \n"
            f"Database `ANALYTICS_DB`  \nSchema `{resolve_marts_schema()}`"
        )
        st.caption("Read only. REPORTER can select from MARTS and nothing else.")
        st.divider()
        st.markdown("### Access check")
        st.caption("Runs a query outside MARTS. The query should be blocked.")
        if st.button("Run access check", **FILL_BUTTON):
            ok, msg = rbac_proof()
            (st.success if ok else st.error)(("Pass: " if ok else "Fail: ") + msg)
        st.divider()
        if st.button("Refresh data", **FILL_BUTTON):
            st.cache_data.clear()
            st.rerun()


def grant_help(err: Exception) -> None:
    try:
        schema = resolve_marts_schema()
    except Exception:
        schema = DEFAULT_MARTS_SCHEMA
    st.error("A Snowflake query failed. This is usually a missing grant or object.")
    st.code(str(err))
    st.info(
        f"The dashboard reads ANALYTICS_DB.{schema} as REPORTER. If the OBTs were just rebuilt, "
        "grant access again, because future grants only cover objects created after they were set."
    )
    st.markdown("**Fix, run as SECURITYADMIN in Snowflake:**")
    st.code(
        "USE ROLE SECURITYADMIN;\n"
        f"GRANT USAGE ON SCHEMA ANALYTICS_DB.{schema} TO ROLE REPORTER;\n"
        f"GRANT SELECT ON ALL VIEWS IN SCHEMA ANALYTICS_DB.{schema} TO ROLE REPORTER;\n"
        f"GRANT SELECT ON FUTURE VIEWS IN SCHEMA ANALYTICS_DB.{schema} TO ROLE REPORTER;\n"
        f"GRANT SELECT ON ALL TABLES IN SCHEMA ANALYTICS_DB.{schema} TO ROLE REPORTER;\n"
        f"GRANT SELECT ON FUTURE TABLES IN SCHEMA ANALYTICS_DB.{schema} TO ROLE REPORTER;",
        language="sql",
    )


# ---------------------------------------------------------------------------
# Styling
# ---------------------------------------------------------------------------
CSS = """
@import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:wght@400;500;600;700&display=swap');
.stApp { background: @BG@; font-family: @FONT@; }
header[data-testid="stHeader"] { background: transparent; }
footer { visibility: hidden; }
.block-container { max-width: 1480px; padding-top: 1.4rem; padding-bottom: 2.5rem; }
[data-testid="stSidebar"] { background: @PANEL@; border-right: 1px solid @LINE@; }

.nw-head { display: flex; justify-content: space-between; align-items: flex-end; flex-wrap: wrap; gap: 16px; margin-bottom: 14px; }
.nw-title { font-size: 1.75rem; font-weight: 600; color: @TEXT@; letter-spacing: -0.01em; line-height: 1.1; }
.nw-sub { font-size: .95rem; color: @MUTED@; margin-top: 4px; }
.nw-pills { display: flex; flex-wrap: wrap; gap: 8px; }
.nw-pill { font-size: .8rem; color: @MUTED@; background: @PANEL@; border: 1px solid @LINE@; border-radius: 999px; padding: 5px 12px; }

div[data-testid="stVerticalBlockBorderWrapper"] { background: @PANEL@; border: 1px solid @LINE@; border-radius: 16px; padding: 1.1rem 1.5rem 1rem; }

[data-testid="stMetric"] { background: @RAISED@; border: 1px solid @LINE@; border-radius: 12px; padding: 12px 16px; }
[data-testid="stMetricLabel"] p { color: @MUTED@; font-size: .8rem; font-weight: 500; }
[data-testid="stMetricValue"] { color: @TEXT@; font-size: 1.5rem; font-weight: 600; font-variant-numeric: tabular-nums; }
[data-testid="stMetricDelta"] { font-size: .78rem; }

.section { margin: 1.5rem 0 .8rem; padding-top: 1rem; border-top: 1px solid @LINE@; }
.section-title { font-size: 1.05rem; font-weight: 600; color: @TEXT@; }
.section-sub { font-size: .84rem; color: @MUTED@; margin-top: 2px; }
.tile-title { font-size: .95rem; font-weight: 600; color: @TEXT@; }
.tile-sub { font-size: .8rem; color: @MUTED@; margin-bottom: 2px; }

.tile-square { aspect-ratio: 1 / 1; display: flex; flex-direction: column; }
.hl-row { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; padding: 8px 0; border-bottom: 1px solid @LINE@; }
.hl-k { color: @MUTED@; font-size: .84rem; }
.hl-body { text-align: right; }
.hl-v { color: @TEXT@; font-weight: 600; font-size: .95rem; font-variant-numeric: tabular-nums; }
.hl-n { color: @MUTED@; font-size: .8rem; }

/* Charts are squares: the wrapper's height comes only from its width, and Plotly fills it. */
div[data-testid="stPlotlyChart"] { position: relative; width: 100%; height: auto !important; aspect-ratio: 1 / 1; min-height: 0 !important; }
div[data-testid="stPlotlyChart"] > .js-plotly-plot { position: absolute !important; inset: 0; }

.stTabs [data-baseweb="tab-list"] { gap: 4px; border-bottom: 1px solid @LINE@; }
.stTabs [data-baseweb="tab"] { background: transparent; color: @MUTED@; padding: 8px 16px; font-size: .95rem; }
.stTabs [aria-selected="true"] { color: @TEXT@; }
.stTabs [data-baseweb="tab-highlight"] { background-color: @TEAL@; }
"""


def inject_css() -> None:
    tokens = {"@BG@": BG, "@PANEL@": PANEL, "@RAISED@": RAISED, "@LINE@": LINE,
              "@TEXT@": TEXT, "@MUTED@": MUTED, "@TEAL@": TEAL, "@FONT@": FONT}
    css = CSS
    for key, value in tokens.items():
        css = css.replace(key, value)
    st.markdown(f"<style>{css}</style>", unsafe_allow_html=True)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    st.set_page_config(page_title="Northwind BI", page_icon="📊", layout="wide",
                       initial_sidebar_state="collapsed")
    inject_css()
    try:
        sidebar()
        header()
        tab_sales, tab_inventory = st.tabs(["Sales overview", "Product inventory"])
        with tab_sales:
            with st.container(border=True):
                sales_page()
        with tab_inventory:
            with st.container(border=True):
                inventory_page()
    except ProgrammingError as e:
        grant_help(e)
    except Exception as e:
        st.error(f"Dashboard error: {e}")


if __name__ == "__main__":
    main()