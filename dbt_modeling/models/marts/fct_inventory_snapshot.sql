{{
    config(
        materialized='table',
        cluster_by=['snapshot_date_key', 'product_key']
    )
}}

with products as (

    select
        product_key,
        product_id,
        product_name,
        category,
        reorder_level,
        target_level,
        minimum_reorder_quantity,
        discontinued

    from {{ ref('dim_product') }}
    where product_key != '-1'

),

dates as (

    select
        date_key,
        date_day

    from {{ ref('dim_date_calendar') }}
    where date_key != -1
      and date_day <= current_date()

),

product_days as (

    select
        d.date_key as snapshot_date_key,
        d.date_day,                                  -- added
        p.product_key,
        p.product_id,
        p.product_name,
        p.category,
        p.reorder_level,
        p.target_level,
        p.minimum_reorder_quantity,
        p.discontinued

    from dates d
    cross join products p

),

transactions as (

    select
        product_id,
        cast(transaction_created_date as date) as txn_date,
        case
            when transaction_type = 1 then quantity      -- Purchased
            when transaction_type = 2 then -quantity     -- Sold
            when transaction_type = 3 then 0             -- On Hold
            when transaction_type = 4 then -quantity     -- Waste
            else 0
        end as stock_delta

    from {{ ref('stg_northwind__inventory_transactions') }}

),

daily_delta as (                                         -- added

    select
        product_id,
        txn_date,
        sum(stock_delta) as daily_delta

    from transactions
    group by product_id, txn_date

),

running_stock as (

    select
        pd.snapshot_date_key,
        pd.product_key,
        pd.reorder_level,                                -- carried through
        pd.target_level,
        pd.minimum_reorder_quantity,
        pd.discontinued,
        coalesce(
            sum(dd.daily_delta) over (
                partition by pd.product_key
                order by pd.snapshot_date_key
                rows unbounded preceding
            ), 0
        ) as units_in_stock

    from product_days pd
    left join daily_delta dd
        on pd.product_id = dd.product_id
        and dd.txn_date = pd.date_day                    -- exact date, not <=

)

select
    snapshot_date_key,
    product_key,
    units_in_stock,
    reorder_level,
    target_level,
    minimum_reorder_quantity,
    discontinued,
    units_in_stock <= reorder_level as is_below_reorder,
    units_in_stock >= target_level as is_at_target,
    current_timestamp()::timestamp_ntz as _loaded_at

from running_stock