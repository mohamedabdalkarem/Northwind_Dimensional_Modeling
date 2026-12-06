with dim_products as (

    select
        {{ dbt_utils.generate_surrogate_key(['id']) }} as product_key,
        id as product_id,
        product_code,
        product_name,
        description,
        category,
        quantity_per_unit,
        standard_cost,
        list_price,
        reorder_level,
        target_level,
        minimum_reorder_quantity,
        discontinued

    from {{ ref('stg_northwind__products') }}
    qualify row_number() over (
        partition by id
        order by _loaded_at desc
    ) = 1

),

unknown_member as (

    select
        '-1' as product_key,
        -1 as product_id,
        'Unknown' as product_code,
        'Unknown' as product_name,
        null as description,
        'Unknown' as category,
        null as quantity_per_unit,
        0 as standard_cost,
        0 as list_price,
        0 as reorder_level,
        0 as target_level,
        0 as minimum_reorder_quantity,
        false as discontinued

)

select * from dim_products
union all
select * from unknown_member
