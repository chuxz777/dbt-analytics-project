with orders as (
    select * from {{ ref('stg_orders') }}
),

customer_totals as (
    select
        customer_id,
        count(*) as total_orders,
        sum(order_amount) as total_amount,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        avg(order_amount) as avg_order_amount
    from orders
    group by customer_id
)

select * from customer_totals
