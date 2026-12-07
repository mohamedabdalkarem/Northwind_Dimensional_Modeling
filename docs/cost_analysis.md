# Cost Analysis

This document explains how Snowflake credits are consumed by the Northwind pipeline,
how to attribute warehouse spend to individual dbt models, and which models are the
largest cost drivers. It also lists the concrete changes that reduce cost without
weakening the pipeline's guarantees.

## 1. Scope and Method

Snowflake bills credits for warehouse running time, not for individual queries. To
estimate a model's cost, this analysis uses two complementary signals:

1. **Warehouse metering** from `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`
   gives the actual credits consumed by each warehouse.
2. **Query history** from `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY` provides the
   `query_tag` attached to each dbt model query and the query execution time. Credits
   are then allocated to models in proportion to their execution time.

The dbt project sets a session-level `query_tag` before each model runs:

```sql
-- dbt_modeling/macros/set_query_tag.sql
alter session set query_tag = '{{ model.name }}';
```

This makes model-level attribution possible. The tag is applied by a `pre-hook` on
every model in `dbt_project.yml`, so the model's own query and most of its downstream
statements carry the model name.

## 2. Warehouse Footprint

| Warehouse | Size | Used by | Auto-suspend | Auto-resume |
|---|---|---|---|---|
| `LOADING_WH` | XSMALL | `LOADER`, ingestion `COPY INTO` | 60 seconds | Yes |
| `TRANSFORM_WH` | XSMALL | `TRANSFORMER`, dbt, `REPORTER`, Streamlit | 60 seconds | Yes |

At XSMALL, each warehouse consumes **1 credit per hour** while running. The billing
clock starts when the warehouse resumes and continues until it suspends, including the
60-second auto-suspend tail.

A shared resource monitor is attached to both warehouses:

```text
PIPELINE_CREDIT_MONITOR
  quota      = 100 credits per month
  notify     = 75% of quota
  suspend    = 100% of quota
```

The monitor is intentionally shared so ingestion and transformation draw from one
monthly budget rather than two independent budgets.

## 3. Credit Attribution Queries

Run these queries with a role that can read `SNOWFLAKE.ACCOUNT_USAGE`
(typically `ACCOUNTADMIN` or a role with the `GLOBAL MONITOR` privilege).

### 3.1 Estimated credits by dbt model

This query estimates model credits from warehouse size and query elapsed time. It is
useful when `QUERY_HISTORY` is available but `WAREHOUSE_METERING_HISTORY` has not yet
been joined.

```sql
with query_history as (

    select
        query_id,
        query_tag,
        warehouse_name,
        warehouse_size,
        start_time,
        total_elapsed_time / 1000.0 as elapsed_seconds,
        case replace(upper(warehouse_size), '-', '')
            when 'XSMALL'   then 1
            when 'SMALL'    then 2
            when 'MEDIUM'   then 4
            when 'LARGE'    then 8
            when 'XLARGE'   then 16
            when '2XLARGE'  then 32
            when '3XLARGE'  then 64
            when '4XLARGE'  then 128
        end as credits_per_hour
    from snowflake.account_usage.query_history
    where start_time >= dateadd('day', -30, current_timestamp())
      and warehouse_name is not null
      and query_tag is not null
      and query_tag <> ''

)

select
    query_tag as model_name,
    count(*) as query_count,
    round(sum(elapsed_seconds), 1) as total_elapsed_seconds,
    round(sum(elapsed_seconds * credits_per_hour) / 3600, 6) as estimated_credits
from query_history
group by query_tag
order by estimated_credits desc;
```

### 3.2 Credits allocated from actual warehouse metering

This query joins query history to metering history and allocates each warehouse-hour's
credits to the `query_tag` values active in that hour.

```sql
with queries as (

    select
        warehouse_name,
        date_trunc('hour', start_time) as hour_start,
        query_tag,
        sum(total_elapsed_time) as total_elapsed_ms
    from snowflake.account_usage.query_history
    where start_time >= dateadd('day', -30, current_timestamp())
      and warehouse_name is not null
      and query_tag is not null
      and query_tag <> ''
    group by 1, 2, 3

),

metering as (

    select
        warehouse_name,
        date_trunc('hour', start_time) as hour_start,
        sum(credits_used) as credits_used
    from snowflake.account_usage.warehouse_metering_history
    where start_time >= dateadd('day', -30, current_timestamp())
    group by 1, 2

),

allocated as (

    select
        q.query_tag,
        q.warehouse_name,
        q.hour_start,
        m.credits_used
            * q.total_elapsed_ms
            / sum(q.total_elapsed_ms) over (
                partition by q.warehouse_name, q.hour_start
            ) as attributed_credits
    from queries q
    join metering m
        on q.warehouse_name = m.warehouse_name
       and q.hour_start = m.hour_start

)

select
    query_tag as model_name,
    round(sum(attributed_credits), 6) as attributed_credits,
    round(100 * sum(attributed_credits) / sum(sum(attributed_credits)) over (), 2) as share_pct
from allocated
group by query_tag
order by attributed_credits desc;
```

### 3.3 Warehouse-level spend

```sql
select
    warehouse_name,
    round(sum(credits_used), 4) as credits_used,
    round(sum(credits_used) * 3, 2) as estimated_cost_usd_at_3_usd_per_credit
from snowflake.account_usage.warehouse_metering_history
where start_time >= dateadd('month', -1, date_trunc('month', current_date()))
group by warehouse_name
order by credits_used desc;
```

Replace the `3` with the account's effective credit price when reporting dollars.
Snowflake pricing varies by cloud, region, and contract.

### 3.4 Attribution caveats

- `QUERY_HISTORY` in `ACCOUNT_USAGE` has latency (up to roughly 45 minutes), so the
  most recent runs may not appear immediately.
- Elapsed time includes time spent queued or blocked on locks. Overlapping queries
  are therefore not perfectly additive, which is why the metering query normalizes
  per warehouse-hour.
- The `ALTER SESSION SET QUERY_TAG` pre-hook is itself a query and may appear with the
  previous tag. Model queries that follow it carry the intended tag.
- dbt tests, `SHOW`, and metadata queries may inherit the last model tag. Treat
  `query_tag` as a model attribution label, not as a perfect statement classifier.
- Dashboard queries are currently untagged, so `REPORTER` spend appears as untagged
  usage in `QUERY_HISTORY`. Tagging the Streamlit session would close that gap.

## 4. Measured Baseline

The latest recorded dbt run in `dbt_modeling/target/run_results.json` (2026-12-06)
built 24 models on an XSMALL warehouse:

| Metric | Value |
|---|---:|
| Wall-clock run time | 14.13 seconds |
| Cumulative model execution time | 31.8 seconds |
| Models built | 24 |
| Estimated compute credits (wall time) | 0.0039 |
| Estimated credits including 60-second suspend tail | 0.0206 |

At one transform run per day, the transform warehouse alone would consume roughly
**0.62 credits per month** in minimum billing and query time. Adding one ingestion run
per day on `LOADING_WH` gives a combined order of **1 credit per month**, before any
dashboard usage. The 100-credit monthly monitor therefore provides a large safety
margin; the monitor exists to catch runaway usage, not to constrain normal operation.

### Top three models by measured execution time

| Rank | Model | Execution time | Share of cumulative time | Estimated credits per run |
|---:|---|---:|---:|---:|
| 1 | `dim_date_calendar` | 3.43 s | 10.8% | 0.000953 |
| 2 | `fct_sales_transaction` | 3.37 s | 10.6% | 0.000936 |
| 3 | `fct_order_lifecycle` | 2.38 s | 7.5% | 0.000661 |

`fct_inventory_snapshot` is a close fourth at 2.35 seconds (7.4%). On the current
Northwind data volume, every model is inexpensive; the ranking matters because it
identifies the models whose cost will grow first as data volume increases.

## 5. Cost Drivers and Fixes

### 5.1 `dim_date_calendar` - full rebuild on every run

**Why it costs:** the model rebuilds the entire 1990-2030 date spine (14,975 rows
including the unknown member) on every dbt run. The table is small, but the model is
rebuilt even when nothing about the calendar changed.

**Fixes:**

- Build the date dimension once and make it incremental or a seed that is refreshed
  only when the date range changes.
- Trim the spine to the range the business actually needs. Sales activity is in 2006,
  and inventory snapshots only need dates up to `current_date()`.
- If the calendar must remain a table, keep it as a table materialization and exclude
  it from routine runs with `--select` tags once it is populated.

### 5.2 `fct_sales_transaction` - incremental merge with a 3-day lookback

**Why it costs:** the model merges on `order_line_id` and reprocesses the last
`fact_sales_lookback_days` (default 3) days on every run. With a growing order-line
table, the lookback window and the merge cost grow together.

**Fixes:**

- Reduce `fact_sales_lookback_days` to 1 unless late-arriving order lines are a known
  requirement.
- Keep `cluster_by=['order_date_key', 'customer_key']` so merge and dashboard filters
  prune micro-partitions.
- Avoid full refreshes for routine runs; reserve them for schema changes.
- If late-arriving data becomes common, use a `delete+insert` incremental strategy for
  the affected date range instead of widening the lookback for every run.

### 5.3 `fct_order_lifecycle` - incremental merge with a 3-day lookback

**Why it costs:** the model merges on `order_id` and reprocesses the last
`fact_lifecycle_lookback_days` (default 3) days. It also joins the date dimension three
times and joins invoices to orders, so the merge query is wider than the sales fact
even though it has fewer rows.

**Fixes:**

- Reduce `fact_lifecycle_lookback_days` to 1 for the same reason as the sales fact.
- Pre-aggregate invoices to one row per order before the join. If an order can have
  multiple invoices, the current join can fan out and make the merge non-deterministic.
- Keep the date keys as integer foreign keys rather than joining on dates in the
  incremental filter.

### 5.4 Watch item: `fct_inventory_snapshot`

`fct_inventory_snapshot` is a full table rebuild: it cross-joins every date from the
calendar with every product and computes a running stock balance. The current data set
produces roughly 13,500 dates x 45 products, about 600,000 rows per run. That is
manageable today, but it is the model with the clearest scaling risk.

**Fixes when volume grows:**

- Append only new snapshot dates instead of rebuilding all history. Use an incremental
  model keyed on `(snapshot_date_key, product_key)` and filter to dates after the
  current maximum.
- Start the date range at the first inventory transaction rather than 1990.
- Pre-aggregate `daily_delta` once and carry the prior balance forward instead of
  scanning all transactions for every date.
- Consider a dynamic table or a scheduled task if the snapshot must stay fresh
  throughout the day.

### 5.5 Consumption-side cost: OBT views and the dashboard

The OBTs (`obt_sales_overview`, `obt_product_inventory`, `obt_customer_reporting`) are
views. Building them costs almost nothing, but every dashboard query re-executes the
joins against the facts and dimensions. Their cost appears under `REPORTER` queries,
not under the dbt model tag.

**Fixes:**

- Set a session query tag in `dashboard/app.py` immediately after connecting, for
  example `alter session set query_tag = 'streamlit_dashboard'`. This makes BI spend
  visible in the same attribution queries.
- Materialize the OBTs as tables if dashboard usage grows or if query latency becomes
  a problem. The trade-off is storage and refresh cost versus predictable read cost.
- Keep the dashboard's 5-minute Streamlit cache; it already prevents repeated queries
  for the same view.
- Use `TRANSFORM_WH` for both dbt and BI today. If reporting becomes heavy, move it to
  a separate warehouse so BI concurrency does not extend dbt warehouse uptime.

## 6. Guardrails and Recommendations

| Recommendation | Effect |
|---|---|
| Keep `AUTO_SUSPEND = 60` on both warehouses | Prevents idle credit burn; 60 seconds is already aggressive. |
| Keep the shared 100-credit resource monitor | Catches runaway queries or accidental full refreshes. |
| Add `STATEMENT_TIMEOUT_IN_SECONDS` to the warehouses | Stops a single bad query from consuming the monthly budget. |
| Tag dashboard sessions | Makes `REPORTER` spend attributable. |
| Reduce fact lookbacks from 3 days to 1 day | Shrinks incremental merge work. |
| Make the inventory snapshot incremental | Removes the largest full-rebuild workload as history grows. |
| Review `QUERY_HISTORY` monthly | Detect new cost drivers before they become recurring spend. |

## 7. Reproducing This Analysis

1. Run the attribution query in section 3.2 against the production account.
2. Export the result to a spreadsheet or BI table.
3. Replace the baseline table in section 4 with the measured credits for the current
   month.
4. Re-run after any change to warehouse size, model materialization, or lookback
   variables.

The dbt run artifacts in `dbt_modeling/target/run_results.json` are regenerated on
every local run and can be used for execution-time comparisons between changes.

## Related Documentation

- [Architecture](architecture.md)
- [Data Dictionary](data_dictionary.md)
- [Project README](../README.md)
