{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        file_format='parquet',
        partition_by=['order_date']
    )
}}

select
    order_id,
    customer_id,
    amount,
    status,
    order_date
from {{ ref('stg_order') }}

