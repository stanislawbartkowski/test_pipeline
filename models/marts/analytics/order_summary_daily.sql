with orders as (
    select * from {{ ref('orders') }}
),

customers as (
    select * from {{ ref('customers') }}
),

order_agg as (
    select
        order_date,
        count(*) as order_count,
        count(distinct customer_id) as distinct_customers,
        sum(amount) as total_amount,
        avg(amount) as avg_order_amount
    from orders
    group by order_date
),

new_customers as (
    select
        signup_date as order_date,
        count(*) as new_customer_count
    from customers
    group by signup_date
)

select
    order_agg.order_date,
    order_agg.order_count,
    order_agg.distinct_customers,
    order_agg.total_amount,
    order_agg.avg_order_amount,
    coalesce(new_customers.new_customer_count, 0) as new_customer_count
from order_agg
left join new_customers on order_agg.order_date = new_customers.order_date
order by order_agg.order_date
