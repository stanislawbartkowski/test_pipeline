{{
    config(
        materialized='incremental',
        unique_key='order_id'
    )
}}

select
    order_id,
    customer_id,
    order_date,
    amount,
    status
from {{ ref('stg_order') }}

{% if is_incremental() %}
where order_date > (select max(order_date) from {{ this }})
{% endif %}
