{#-
    Each run replaces the order_date values present in the new batch
    (insert_overwrite on partition_by).

    On Databricks the managed Iceberg shim (macros/managed_iceberg_shim.sql)
    keeps order_date as the REPLACE ON column but lays the table out with
    CLUSTER BY (customer_id) instead of PARTITIONED BY (order_date).
    dev-spark has no liquid clustering, so there the table is partitioned
    by order_date.
-#}
{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by=['order_date'],
        liquid_clustered_by=['customer_id'] if target.type == 'databricks' else none
    )
}}

select
    order_id,
    customer_id,
    amount,
    status,
    order_date
from {{ ref('stg_order') }}
