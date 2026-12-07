"""Northwind BI dashboard.

Connects to Snowflake as REPORTER (key-pair auth). REPORTER can SELECT only from
ANALYTICS_DB.MARTS (see infra/snowflake/03_roles_rbac.sql), and this app proves it.

Two dashboard views, switched with the pills at the top. Each view fits one laptop
screen with no scrolling: KPI cards with trend sparklines, a row of main charts, then
a row of breakdown charts. Chart heights are set in the layout block below.
"""
from __future__ import annotations

import inspect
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

DEFAULT_MARTS_SCHEMA = "MARTS"
TOP_N = 8

# Layout sizes in pixels. Lower these to make both views shorter.
KPI_H = 116
CHART_TOP = 280
CHART_ROW = 240
TABLE_H = CHART_TOP - 26

# Design tokens. Mirrored in .streamlit/config.toml.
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
DEFAULT_HOVER = "%{y}<br>%{x:$,.0f}"
TIME_RANGES = {"3M": 3, "6M": 6, "12M": 12, "All": None}


# Streamlit renamed use_container_width to width="stretch". Use whichever this version has.
def _fill(fn) -> dict:
    return {"width": "stretch"} if "width" in inspect.signature(fn).parameters else {"use_container_width": True}


FILL_CHART = _fill(st.plotly_chart)
FILL_TABLE = _fill(st.dataframe)
FILL_BUTTON = _fill(st.button)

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
# Formatting and helpers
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


def short(text, n: int = 26) -> str:
    text = str(text)
    return text if len(text) <= n else text[: n - 1].rstrip() + "…"


def count_label(n: int, word: str) -> str:
    return f"{n:,} {word}" if n == 1 else f"{n:,} {word}s"


def pct_change(now, before):
    if pd.isna(now) or pd.isna(before) or before == 0:
        return None
    return (now / before - 1) * 100


def last_pct(series):
    s = pd.Series(series).dropna()
    return pct_change(s.iloc[-1], s.iloc[-2]) if len(s) >= 2 else None


def last_pts(series):
    s = pd.Series(series).dropna()
    return (s.iloc[-1] - s.iloc[-2]) * 100 if len(s) >= 2 else None


def fold_small(df: pd.DataFrame, label: str, value: str, n: int) -> pd.DataFrame:
    """Keep the top n rows and fold the rest into one 'Other' row."""
    df = df[[label, value]].sort_values(value, ascending=False).reset_index(drop=True)
    if len(df) <= n:
        return df
    other = pd.DataFrame({label: [f"Other ({len(df) - n})"], value: [df[value].iloc[n:].sum()]})
    return pd.concat([df.iloc[:n], other], ignore_index=True)


def sparkline(values, color: str, w: int = 240, h: int = 30) -> str:
    """Tiny trend line for a KPI card, drawn as inline SVG. Empty if fewer than 2 points."""
    vals = [float(v) for v in values if pd.notna(v)]
    if len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    span = (hi - lo) or 1.0
    step = w / (len(vals) - 1)
    pts = [(i * step, (h - 3) - (v - lo) / span * (h - 6)) for i, v in enumerate(vals)]
    line = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
    area = f"0,{h} {line} {w},{h}"
    return (
        f"<svg class='spark' viewBox='0 0 {w} {h}' preserveAspectRatio='none'>"
        f"<polygon points='{area}' fill='{color}' fill-opacity='0.14'/>"
        f"<polyline points='{line}' fill='none' stroke='{color}' stroke-width='2' "
        "stroke-linejoin='round' stroke-linecap='round' vector-effect='non-scaling-stroke'/>"
        "</svg>"
    )


def delta_html(change, *, unit: str = "%", good_when_up: bool = True, vs: str = "vs prior month") -> str:
    if change is None or pd.isna(change):
        return "<div class='kpi-delta flat'>no earlier period</div>"
    up = change >= 0
    good = up if good_when_up else not up
    arrow = "▲" if up else "▼"
    amount = f"{abs(change):.1f} pts" if unit == "pts" else f"{abs(change):.1f}%"
    cls = "good" if good else "bad"
    return f"<div class='kpi-delta {cls}'>{arrow} {amount} {escape(vs)}</div>"


def trend_or(series, color: str, note: str = "Trend appears after the next snapshot") -> str:
    return sparkline(series, color) or f"<div class='kpi-note'>{escape(note)}</div>"


def kpi(label: str, value: str, delta: str = "", trend: str = "") -> None:
    st.markdown(
        f"<div class='kpi'><div class='kpi-label'>{escape(label)}</div>"
        f"<div class='kpi-value'>{escape(value)}</div>{delta}{trend}</div>",
        unsafe_allow_html=True,
    )


def tile(title: str, sub: str | None = None) -> None:
    sub_html = f"<span class='tile-sub'>{escape(sub)}</span>" if sub else ""
    st.markdown(
        f"<div class='tile'><span class='tile-title'>{escape(title)}</span>{sub_html}</div>",
        unsafe_allow_html=True,
    )


def bar_title(title: str, note: str = "") -> None:
    note_html = f"<span>{escape(note)}</span>" if note else ""
    st.markdown(f"<div class='bar-title'>{escape(title)}{note_html}</div>", unsafe_allow_html=True)


def pick(options: list[str], default: str, key: str, label: str) -> str:
    """Pill-style single choice. Falls back to a radio button on older Streamlit."""
    seg = getattr(st, "segmented_control", None)
    if seg is not None:
        try:
            return seg(label, options, default=default, key=key, label_visibility="collapsed") or default
        except TypeError:
            pass
    return st.radio(label, options, index=options.index(default), key=key,
                    horizontal=True, label_visibility="collapsed")


def style(fig: go.Figure, height: int, *, grid: str = "y", x_money: bool = False,
          y_money: bool = False, x_date: str | None = None, legend: bool = False,
          legend_pos: str = "top", pie: bool = False) -> go.Figure:
    if legend and legend_pos == "bottom":
        legend_xy = dict(orientation="h", yanchor="top", y=-0.02, xanchor="center", x=0.5)
        bottom = 44
    else:
        legend_xy = dict(orientation="h", yanchor="bottom", y=1.0, xanchor="right", x=1)
        bottom = 4
    top = 26 if (legend and legend_pos != "bottom") else 6
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        colorway=SERIES,
        height=height,
        autosize=True,
        font=dict(family=FONT, size=11, color=MUTED),
        hoverlabel=dict(bgcolor=RAISED, bordercolor=LINE, font=dict(family=FONT, size=12, color=TEXT)),
        margin=dict(l=4, r=12, t=top, b=bottom),
        showlegend=legend,
        legend=dict(**legend_xy, font=dict(size=10, color=MUTED), bgcolor="rgba(0,0,0,0)"),
        bargap=0.32,
    )
    if pie:
        return fig
    axis = dict(zeroline=False, showline=False, ticks="", automargin=True, title_text="",
                tickfont=dict(size=10))
    fig.update_xaxes(**axis, showgrid=grid in ("x", "both"), gridcolor=LINE, griddash="dot")
    fig.update_yaxes(**axis, showgrid=grid in ("y", "both"), gridcolor=LINE, griddash="dot")
    if x_money:
        fig.update_xaxes(tickprefix="$", tickformat="~s")
    if y_money:
        fig.update_yaxes(tickprefix="$", tickformat="~s")
    if x_date:
        fig.update_xaxes(tickformat=x_date)
    return fig


def hbar(labels, values, colors, height: int, *, text=None, custom=None,
         hover: str = DEFAULT_HOVER, money_axis: bool = True, label_len: int = 26) -> go.Figure:
    """Ranking bars. Pass labels smallest first so the largest sits at the top."""
    labels = [short(v, label_len) for v in labels]
    values = [float(v) for v in values]
    top = max(values) if values else 1.0
    fig = go.Figure(go.Bar(
        y=labels, x=values, orientation="h",
        marker=dict(color=colors, line=dict(width=0)),
        text=text if text is not None else [money(v) for v in values],
        textposition="outside", cliponaxis=False,
        textfont=dict(color=TEXT, size=11),
        customdata=list(custom) if custom is not None else None,
        hovertemplate=hover + "<extra></extra>",
    ))
    fig.update_xaxes(range=[0, (top * 1.3) or 1.0])
    return style(fig, height, grid="x", x_money=money_axis)


def table(df: pd.DataFrame, height: int = TABLE_H, config: dict | None = None) -> None:
    st.dataframe(df, hide_index=True, height=height, column_config=config, **FILL_TABLE)


def export_table(df: pd.DataFrame, name: str, config: dict | None = None) -> None:
    """Table sized to its rows, with a CSV download underneath."""
    height = min(360, 38 * (len(df) + 1) + 8)
    st.dataframe(df, hide_index=True, height=height, column_config=config, **FILL_TABLE)
    st.download_button(
        f"Download {name} (CSV)",
        df.to_csv(index=False),
        file_name=f"northwind_{name.replace(' ', '_')}.csv",
        mime="text/csv",
        key=f"dl_{name}",
    )


# ---------------------------------------------------------------------------
# View 1: Sales overview
# ---------------------------------------------------------------------------
def sales_page(raw: pd.DataFrame) -> None:
    if raw.empty:
        st.info("OBT_SALES_OVERVIEW returned no rows.")
        return

    as_of = raw["PERIOD"].max()
    cats = sorted(raw["PRODUCT_CATEGORY"].dropna().unique().tolist())
    countries = sorted(raw["CUSTOMER_COUNTRY"].dropna().unique().tolist())
    note = f"Data through {as_of:%b %Y}" if pd.notna(as_of) else ""

    bar = st.columns([3, 2, 1, 1], gap="small")
    with bar[0]:
        bar_title("Sales overview", note)
    with bar[1]:
        rng = pick(list(TIME_RANGES), "All", key="sales_range", label="Time range")
    with bar[2]:
        with st.popover("Filters"):
            sel_cats = st.multiselect("Product category", cats, default=cats, key="sales_cats")
            sel_countries = st.multiselect("Customer country", countries, default=countries, key="sales_countries")

    df = raw[raw["PRODUCT_CATEGORY"].isin(sel_cats) & raw["CUSTOMER_COUNTRY"].isin(sel_countries)]
    months = TIME_RANGES[rng]
    if months and pd.notna(as_of):
        df = df[df["PERIOD"] >= as_of - pd.DateOffset(months=months - 1)]
    if df.empty:
        st.info("No sales match these filters. Widen the time range, category or country.")
        return

    m = (
        df.dropna(subset=["PERIOD"])
        .groupby("PERIOD")
        .agg(
            net=("NET_AMOUNT", "sum"),
            orders=("ORDER_NUMBER", "nunique"),
            customers=("CUSTOMER_COMPANY", "nunique"),
            disc=("DISCOUNT", lambda s: float((s.fillna(0) > 0).mean())),
        )
        .reset_index()
        .sort_values("PERIOD")
    )
    if m.empty:
        st.info("Sales rows have no valid order dates, so there is nothing to plot.")
        return
    m["aov"] = m["net"] / m["orders"].where(m["orders"] > 0)

    total_net = float(df["NET_AMOUNT"].sum())
    n_orders = int(df["ORDER_NUMBER"].nunique())
    n_customers = int(df["CUSTOMER_COMPANY"].nunique())
    disc_share = float((df["DISCOUNT"].fillna(0) > 0).mean())
    aov = total_net / n_orders if n_orders else 0.0

    with bar[3]:
        with st.popover("Export"):
            st.download_button("Sales lines (CSV)", df.to_csv(index=False),
                               file_name="northwind_sales_lines.csv", mime="text/csv", key="dl_sales_lines")
            st.download_button("Monthly summary (CSV)", m.to_csv(index=False),
                               file_name="northwind_sales_monthly.csv", mime="text/csv", key="dl_sales_monthly")

    # KPI cards with monthly sparklines
    k = st.columns(5, gap="small")
    cards = [
        ("Net sales", money(total_net), last_pct(m["net"]), m["net"], TEAL),
        ("Orders", f"{n_orders:,}", last_pct(m["orders"]), m["orders"], GOLD),
        ("Avg order value", money(aov), last_pct(m["aov"]), m["aov"], BLUE),
        ("Active customers", f"{n_customers:,}", last_pct(m["customers"]), m["customers"], VIOLET),
    ]
    for col, (label, value, change, series, color) in zip(k, cards):
        with col:
            kpi(label, value, delta_html(change), sparkline(series, color))
    with k[4]:
        kpi("Discounted lines", f"{disc_share:.0%}",
            delta_html(last_pts(m["disc"]), unit="pts", good_when_up=False),
            sparkline(m["disc"] * 100, CORAL))

    # Row 1: trend and category mix
    r1 = st.columns([2, 1], gap="medium")
    with r1[0]:
        tile("Monthly net sales", "with 3-month average")
        avg3 = m["net"].rolling(3, min_periods=1).mean()
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=m["PERIOD"], y=m["net"], name="Net sales", mode="lines+markers",
            line=dict(color=TEAL, width=2.4), marker=dict(size=5, color=TEAL),
            fill="tozeroy", fillcolor="rgba(60,196,180,0.12)",
            hovertemplate="%{x|%b %Y}<br>%{y:$,.0f}<extra></extra>",
        ))
        fig.add_trace(go.Scatter(
            x=m["PERIOD"], y=avg3, name="3-month average", mode="lines",
            line=dict(color=GOLD, width=1.6, dash="dot"),
            hovertemplate="%{x|%b %Y}<br>average %{y:$,.0f}<extra></extra>",
        ))
        st.plotly_chart(style(fig, CHART_TOP, y_money=True, x_date="%b %y", legend=True),
                        config=PLOT_CONFIG, **FILL_CHART)
    with r1[1]:
        cat = df.groupby("PRODUCT_CATEGORY")["NET_AMOUNT"].sum().rename("net").reset_index()
        n_cats = len(cat)
        cat = fold_small(cat, "PRODUCT_CATEGORY", "net", 7).sort_values("net")
        share = cat["net"] / (cat["net"].sum() or 1)
        colors = [MUTED if str(c).startswith("Other") else TEAL for c in cat["PRODUCT_CATEGORY"]]
        tile("Revenue by category", f"{count_label(n_cats, 'category')}, share of net sales")
        st.plotly_chart(hbar(cat["PRODUCT_CATEGORY"], cat["net"], colors, CHART_TOP,
                             text=[f"{s:.0%}" for s in share]),
                        config=PLOT_CONFIG, **FILL_CHART)

    # Row 2: what sells
    r2 = st.columns(4, gap="medium")
    with r2[0]:
        prod = df.groupby("PRODUCT_NAME")["NET_AMOUNT"].sum().nlargest(TOP_N).sort_values()
        tile("Top products", f"top {len(prod)} by net sales")
        st.plotly_chart(hbar(prod.index, prod.values, TEAL, CHART_ROW), config=PLOT_CONFIG, **FILL_CHART)
    with r2[1]:
        cust = (df.groupby(["CUSTOMER_COMPANY", "CUSTOMER_COUNTRY"])["NET_AMOUNT"].sum()
                .reset_index().nlargest(TOP_N, "NET_AMOUNT").sort_values("NET_AMOUNT"))
        tile("Top customers", "hover to see country")
        st.plotly_chart(hbar(cust["CUSTOMER_COMPANY"], cust["NET_AMOUNT"], TEAL, CHART_ROW,
                             custom=cust["CUSTOMER_COUNTRY"], hover="%{y}<br>%{customdata}<br>%{x:$,.0f}"),
                        config=PLOT_CONFIG, **FILL_CHART)
    with r2[2]:
        reps = df.groupby("EMPLOYEE_NAME")["NET_AMOUNT"].sum().nlargest(TOP_N).sort_values()
        tile("Sales reps", f"top {len(reps)} by net sales")
        st.plotly_chart(hbar(reps.index, reps.values, BLUE, CHART_ROW), config=PLOT_CONFIG, **FILL_CHART)
    with r2[3]:
        ctry = df.groupby("CUSTOMER_COUNTRY")["NET_AMOUNT"].sum().nlargest(TOP_N).sort_values()
        ctry_share = ctry / (total_net or 1)
        tile("Sales by country", "label shows share")
        st.plotly_chart(hbar(ctry.index, ctry.values, GREEN, CHART_ROW,
                             text=[f"{s:.0%}" for s in ctry_share]),
                        config=PLOT_CONFIG, **FILL_CHART)

    with st.expander("Detail tables"):
        t1, t2, t3 = st.tabs(["Products", "Customers", "Sales reps"])
        money_cfg = {"Net sales": st.column_config.NumberColumn(format="$%d")}
        with t1:
            tbl = (df.groupby(["PRODUCT_NAME", "PRODUCT_CATEGORY"], as_index=False)
                   .agg(**{"Net sales": ("NET_AMOUNT", "sum"), "Units": ("QUANTITY", "sum")})
                   .rename(columns={"PRODUCT_NAME": "Product", "PRODUCT_CATEGORY": "Category"})
                   .sort_values("Net sales", ascending=False))
            export_table(tbl, "products", {**money_cfg, "Units": st.column_config.NumberColumn(format="%d")})
        with t2:
            tbl = (df.groupby(["CUSTOMER_COMPANY", "CUSTOMER_COUNTRY"], as_index=False)
                   .agg(**{"Net sales": ("NET_AMOUNT", "sum"), "Orders": ("ORDER_NUMBER", "nunique")})
                   .rename(columns={"CUSTOMER_COMPANY": "Customer", "CUSTOMER_COUNTRY": "Country"})
                   .sort_values("Net sales", ascending=False))
            export_table(tbl, "customers", {**money_cfg, "Orders": st.column_config.NumberColumn(format="%d")})
        with t3:
            tbl = (df.groupby("EMPLOYEE_NAME", as_index=False)
                   .agg(**{"Net sales": ("NET_AMOUNT", "sum"), "Orders": ("ORDER_NUMBER", "nunique")})
                   .rename(columns={"EMPLOYEE_NAME": "Sales rep"})
                   .sort_values("Net sales", ascending=False))
            export_table(tbl, "sales reps", {**money_cfg, "Orders": st.column_config.NumberColumn(format="%d")})


# ---------------------------------------------------------------------------
# View 2: Product inventory
# ---------------------------------------------------------------------------
def inventory_page(raw: pd.DataFrame) -> None:
    if raw.empty:
        st.info("OBT_PRODUCT_INVENTORY returned no rows.")
        return

    latest = raw["SNAPSHOT"].max()
    snap_txt = f"Snapshot {latest:%b %d, %Y}" if pd.notna(latest) else "Snapshot date unknown"
    cats = sorted(raw["PRODUCT_CATEGORY"].dropna().unique().tolist())

    bar = st.columns([3, 2, 1, 1], gap="small")
    with bar[2]:
        with st.popover("Filters"):
            sel_cats = st.multiselect("Product category", cats, default=cats, key="inv_cats")
            show_disc = st.toggle("Include discontinued", value=True, key="inv_disc")

    inv = raw[raw["PRODUCT_CATEGORY"].isin(sel_cats)]
    if not show_disc:
        inv = inv[~inv["DISCONTINUED"]]
    cur = inv[inv["SNAPSHOT"] == latest].copy()
    if cur.empty:
        with bar[0]:
            bar_title("Product inventory", snap_txt)
        st.info("No products match these filters.")
        return

    cur["STATUS"] = "Between reorder and target"
    cur.loc[cur["IS_AT_TARGET"], "STATUS"] = "At or above target"
    cur.loc[cur["IS_BELOW_REORDER"], "STATUS"] = "Below reorder"
    cover = cur["UNITS_IN_STOCK"] / cur["REORDER_LEVEL"].where(cur["REORDER_LEVEL"] > 0)
    cur["COVER"] = cover.clip(0, 1).fillna(1.0)

    n = len(cur)
    below = cur[cur["IS_BELOW_REORDER"]]
    at_target = cur[cur["IS_AT_TARGET"]]
    value_total = float(cur["INVENTORY_VALUE"].sum())
    below_value = float(below["INVENTORY_VALUE"].sum())

    hist = (
        inv.assign(
            BELOW=inv["IS_BELOW_REORDER"].astype(int),
            AT=inv["IS_AT_TARGET"].astype(int),
            BELOW_VALUE=inv["INVENTORY_VALUE"].where(inv["IS_BELOW_REORDER"], 0.0),
        )
        .dropna(subset=["SNAPSHOT"])
        .groupby("SNAPSHOT")
        .agg(value=("INVENTORY_VALUE", "sum"), below=("BELOW", "sum"),
             below_value=("BELOW_VALUE", "sum"), at_target=("AT", "sum"),
             products=("PRODUCT_ID", "nunique"))
        .reset_index()
        .sort_values("SNAPSHOT")
    )

    reorder = below.sort_values(["UNITS_SHORT", "INVENTORY_VALUE"], ascending=False)
    reorder_view = pd.DataFrame({
        "Product": reorder["PRODUCT_NAME"].values,
        "Category": reorder["PRODUCT_CATEGORY"].values,
        "In stock": reorder["UNITS_IN_STOCK"].values,
        "Reorder at": reorder["REORDER_LEVEL"].values,
        "Units short": reorder["UNITS_SHORT"].values,
        "Stock vs reorder": reorder["COVER"].values,
        "Min order": reorder["MINIMUM_REORDER_QUANTITY"].values,
    })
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

    with bar[0]:
        bar_title("Product inventory", f"{snap_txt} · {count_label(n, 'product')}")
    with bar[3]:
        with st.popover("Export"):
            st.download_button("Reorder list (CSV)", reorder_view.to_csv(index=False),
                               file_name="northwind_reorder_list.csv", mime="text/csv", key="dl_inv_reorder")
            st.download_button("Snapshot (CSV)", full.to_csv(index=False),
                               file_name="northwind_inventory_snapshot.csv", mime="text/csv", key="dl_inv_snapshot")

    # KPI cards with trends across snapshots
    vs = "vs prior snapshot"
    k = st.columns(5, gap="small")
    with k[0]:
        kpi("Inventory value", money(value_total), delta_html(last_pct(hist["value"]), vs=vs),
            trend_or(hist["value"], TEAL))
    with k[1]:
        kpi("Products tracked", f"{n:,}", delta_html(last_pct(hist["products"]), vs=vs),
            trend_or(hist["products"], BLUE))
    with k[2]:
        kpi("Below reorder", f"{len(below):,}", delta_html(last_pct(hist["below"]), good_when_up=False, vs=vs),
            trend_or(hist["below"], CORAL))
    with k[3]:
        kpi("Value below reorder", money(below_value),
            delta_html(last_pct(hist["below_value"]), good_when_up=False, vs=vs),
            trend_or(hist["below_value"], CORAL))
    with k[4]:
        kpi("At or above target", f"{len(at_target):,}", delta_html(last_pct(hist["at_target"]), vs=vs),
            trend_or(hist["at_target"], GREEN))

    # Row 1: what needs reordering, and stock health
    r1 = st.columns([2, 1], gap="medium")
    with r1[0]:
        tile("Reorder list", f"{count_label(len(below), 'product')} below reorder, biggest shortfall first")
        if below.empty:
            st.success("Nothing is below its reorder level.")
        else:
            table(reorder_view, min(TABLE_H, 38 * (len(reorder_view) + 1) + 8), {
                "In stock": st.column_config.NumberColumn(format="%d"),
                "Reorder at": st.column_config.NumberColumn(format="%d"),
                "Units short": st.column_config.NumberColumn(format="%d"),
                "Min order": st.column_config.NumberColumn(format="%d"),
                "Stock vs reorder": st.column_config.ProgressColumn(min_value=0, max_value=1, format="percent"),
            })
    with r1[1]:
        tile("Stock health", "products by status")
        counts = cur["STATUS"].value_counts().reindex(list(STATUS), fill_value=0)
        fig = go.Figure(go.Pie(
            labels=list(counts.index), values=[int(v) for v in counts.values],
            hole=0.66, sort=False, direction="clockwise",
            marker=dict(colors=[STATUS[s] for s in counts.index], line=dict(color=PANEL, width=3)),
            textinfo="none",
            hovertemplate="%{label}<br>%{value} products (%{percent})<extra></extra>",
        ))
        fig.add_annotation(x=0.5, y=0.5, xref="paper", yref="paper", showarrow=False,
                           text=f"<b>{n:,}</b><br>products", font=dict(size=18, color=TEXT, family=FONT))
        st.plotly_chart(style(fig, CHART_TOP, pie=True, legend=True, legend_pos="bottom"),
                        config=PLOT_CONFIG, **FILL_CHART)

    # Row 2: where the value sits and what is short
    r2 = st.columns(4, gap="medium")
    with r2[0]:
        cat_val = cur.groupby("PRODUCT_CATEGORY")["INVENTORY_VALUE"].sum().sort_values()
        tile("Value by category", count_label(len(cat_val), "category"))
        st.plotly_chart(hbar(cat_val.index, cat_val.values, TEAL, CHART_ROW), config=PLOT_CONFIG, **FILL_CHART)
    with r2[1]:
        top_items = cur.nlargest(TOP_N, "INVENTORY_VALUE").sort_values("INVENTORY_VALUE")
        tile("Top products by value", "bar color shows status")
        st.plotly_chart(hbar(top_items["PRODUCT_NAME"], top_items["INVENTORY_VALUE"],
                             [STATUS[s] for s in top_items["STATUS"]], CHART_ROW),
                        config=PLOT_CONFIG, **FILL_CHART)
    with r2[2]:
        tile("Stock vs reorder level", "under the line: reorder")
        fig = go.Figure()
        for label, color in STATUS.items():
            part = cur[cur["STATUS"] == label]
            fig.add_trace(go.Scatter(
                x=part["REORDER_LEVEL"], y=part["UNITS_IN_STOCK"], mode="markers", name=label,
                text=part["PRODUCT_NAME"], marker=dict(color=color, size=8, opacity=0.85, line=dict(width=0)),
                hovertemplate="%{text}<br>in stock %{y:,.0f}, reorder at %{x:,.0f}<extra></extra>",
            ))
        top = pd.concat([cur["REORDER_LEVEL"], cur["UNITS_IN_STOCK"]]).max()
        top = float(top) if pd.notna(top) and top > 0 else 1.0
        fig.add_shape(type="line", x0=0, y0=0, x1=top, y1=top, line=dict(color=MUTED, width=1, dash="dot"))
        st.plotly_chart(style(fig, CHART_ROW, grid="both"), config=PLOT_CONFIG, **FILL_CHART)
    with r2[3]:
        if below.empty:
            tile("Largest shortfalls", "units below reorder level")
            st.success("No shortfalls right now.")
        else:
            short_items = below.nlargest(TOP_N, "UNITS_SHORT").sort_values("UNITS_SHORT")
            tile("Largest shortfalls", "units below reorder level")
            st.plotly_chart(hbar(short_items["PRODUCT_NAME"], short_items["UNITS_SHORT"], CORAL, CHART_ROW,
                                 text=[f"{v:,.0f} units" for v in short_items["UNITS_SHORT"]],
                                 hover="%{y}<br>%{x:,.0f} units short", money_axis=False),
                            config=PLOT_CONFIG, **FILL_CHART)

    with st.expander("All products in this snapshot"):
        export_table(full, "all products", {
            "In stock": st.column_config.NumberColumn(format="%d"),
            "Reorder at": st.column_config.NumberColumn(format="%d"),
            "Target": st.column_config.NumberColumn(format="%d"),
            "List price": st.column_config.NumberColumn(format="$%.2f"),
            "Inventory value": st.column_config.NumberColumn(format="$%d"),
        })


# ---------------------------------------------------------------------------
# Connection info, access check and error help
# ---------------------------------------------------------------------------
def rbac_proof() -> tuple[bool, str]:
    """Prove REPORTER cannot read outside ANALYTICS_DB.MARTS."""
    try:
        run_query("select 1 from RAW_DB.NORTHWIND.ORDERS limit 1")
        return False, "REPORTER could read RAW_DB.NORTHWIND.ORDERS (unexpected)."
    except Exception as e:
        return True, str(e).split("\n")[0]


def connection_popover() -> None:
    with st.popover("Connection"):
        st.markdown(
            f"Role `REPORTER`  \nWarehouse `{_warehouse()}`  \n"
            f"Database `ANALYTICS_DB`  \nSchema `{resolve_marts_schema()}`"
        )
        st.caption("Read only. REPORTER can select from MARTS and nothing else.")
        if st.button("Run access check", key="access_check"):
            ok, msg = rbac_proof()
            (st.success if ok else st.error)(("Pass: " if ok else "Fail: ") + msg)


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
header[data-testid="stHeader"], [data-testid="stToolbar"], [data-testid="stDecoration"], footer { display: none !important; }
.stApp { background: @BG@; font-family: @FONT@; }
.block-container { max-width: 1600px; padding: .7rem 1.2rem .6rem; }
[data-testid="stVerticalBlock"] { gap: .5rem; }
div[data-testid="stVerticalBlockBorderWrapper"] { background: @PANEL@; border: 1px solid @LINE@; border-radius: 16px; padding: .8rem 1.1rem .6rem; }

.brand { display: flex; align-items: center; gap: 10px; height: 38px; }
.logo { width: 30px; height: 30px; border-radius: 9px; background: linear-gradient(135deg, @TEAL@, @BLUE@); color: @BG@; font-weight: 700; display: inline-flex; align-items: center; justify-content: center; font-size: .95rem; }
.brand-name { font-size: 1rem; font-weight: 600; color: @TEXT@; }

.bar-title { display: flex; align-items: center; gap: 10px; height: 38px; font-size: 1.05rem; font-weight: 600; color: @TEXT@; }
.bar-title span { font-size: .8rem; font-weight: 400; color: @MUTED@; }

.kpi { background: @RAISED@; border: 1px solid @LINE@; border-radius: 12px; padding: 9px 13px 8px; min-height: @KPI_H@px; box-sizing: border-box; display: flex; flex-direction: column; }
.kpi-label { font-size: .76rem; font-weight: 500; color: @MUTED@; }
.kpi-value { font-size: 1.42rem; font-weight: 600; color: @TEXT@; line-height: 1.2; font-variant-numeric: tabular-nums; }
.kpi-delta { font-size: .72rem; margin-top: 1px; }
.kpi-delta.good { color: @GREEN@; }
.kpi-delta.bad { color: @CORAL@; }
.kpi-delta.flat { color: @MUTED@; }
.kpi-note { font-size: .72rem; color: @MUTED@; margin-top: auto; }
.spark { display: block; width: 100%; height: 30px; margin-top: auto; }

.tile { line-height: 1.3; margin: 8px 0 2px; }
.tile-title { font-size: .9rem; font-weight: 600; color: @TEXT@; }
.tile-sub { font-size: .76rem; color: @MUTED@; margin-left: 8px; }

.stTabs [data-baseweb="tab-list"] { gap: 4px; border-bottom: 1px solid @LINE@; }
.stTabs [data-baseweb="tab"] { background: transparent; color: @MUTED@; padding: 6px 14px; }
.stTabs [aria-selected="true"] { color: @TEXT@; }
.stTabs [data-baseweb="tab-highlight"] { background-color: @TEAL@; }
"""


def inject_css() -> None:
    tokens = {
        "@BG@": BG, "@PANEL@": PANEL, "@RAISED@": RAISED, "@LINE@": LINE, "@TEXT@": TEXT,
        "@MUTED@": MUTED, "@TEAL@": TEAL, "@BLUE@": BLUE, "@GREEN@": GREEN, "@CORAL@": CORAL,
        "@FONT@": FONT, "@KPI_H@": str(KPI_H),
    }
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
        top = st.columns([2, 3, 2], gap="small")
        with top[0]:
            st.markdown(
                "<div class='brand'><span class='logo'>N</span><span class='brand-name'>Northwind BI</span></div>",
                unsafe_allow_html=True,
            )
        with top[1]:
            view = pick(["Sales overview", "Product inventory"], "Sales overview", key="nav", label="View")
        with top[2]:
            tools = st.columns(2, gap="small")
            with tools[0]:
                connection_popover()
            with tools[1]:
                if st.button("Refresh data", key="refresh", **FILL_BUTTON):
                    st.cache_data.clear()
                    st.rerun()

        with st.container(border=True):
            if view == "Product inventory":
                inventory_page(load_inventory())
            else:
                sales_page(load_sales())
    except ProgrammingError as e:
        grant_help(e)
    except Exception as e:
        st.error(f"Dashboard error: {e}")


if __name__ == "__main__":
    main()