-- tests/orphan_facts.sql
-- Fails if the count of fact rows pointing at surrogate key -1 (unknown member)
-- exceeds the tolerance. Catches dimension load failures that leave facts orphaned.
-- Tolerance: allow up to 50 orphan rows; above that something is wrong.
with orphan_count as (
    select count(*) as cnt
    from {{ ref('fct_sales_transaction') }}
    where customer_key = '-1'
       or product_key = '-1'
       or employee_key = '-1'
       or shipper_key = '-1'
       or order_date_key = '-1'
)
select cnt as orphan_count, 'orphan_rows_exceed_tolerance' as failure_reason
from orphan_count
where cnt > 50
