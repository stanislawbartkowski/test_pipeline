{{
    config(
        materialized='incremental',
        unique_key='customer_id'
    )
}}

select
    customer_id,
    first_name,
    last_name,
    email,
    signup_date
from {{ ref('stg_customer') }}

{% if is_incremental() %}
where signup_date > (select max(signup_date) from {{ this }})
{% endif %}
