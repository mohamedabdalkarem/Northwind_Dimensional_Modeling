-- tests/revenue_reconciliation.sql
-- Fails if total net_amount in staging order lines != total net_amount in fct_sales_transaction.
-- Catches dropped or duplicated rows between staging and the fact table.
with staging as (
    select
        sum(quantity * unit_price * (1 - discount)) as staging_net_amount
    from {{ ref('stg_northwind__order_details') }}
),
fact as (
    select
        sum(net_amount) as fact_net_amount
    from {{ ref('fct_sales_transaction') }}
)
select
    staging.staging_net_amount,
    fact.fact_net_amount,
    abs(staging.staging_net_amount - fact.fact_net_amount) as abs_diff
from staging
cross join fact
where abs(staging.staging_net_amount - fact.fact_net_amount) > 0.01
