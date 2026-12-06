-- tests/scd_integrity.sql
-- Fails if any customer has overlapping valid_from/valid_to windows.
-- Catches SCD Type 2 load bugs where a customer gets two active rows at once.
-- Assumes dim_customer carries valid_from / valid_to (Type 2 SCD).
with overlaps as (
    select
        curr.customer_id,
        curr.valid_from as curr_valid_from,
        curr.valid_to as curr_valid_to,
        prev.valid_from as prev_valid_from,
        prev.valid_to as prev_valid_to
    from {{ ref('dim_customer') }} curr
    join {{ ref('dim_customer') }} prev
        on curr.customer_id = prev.customer_id
       and curr.customer_key != prev.customer_key
       and curr.valid_from < prev.valid_to
       and curr.valid_to > prev.valid_from
)
select
    customer_id,
    curr_valid_from,
    curr_valid_to,
    prev_valid_from,
    prev_valid_to,
    'overlapping_scd_windows' as failure_reason
from overlaps
