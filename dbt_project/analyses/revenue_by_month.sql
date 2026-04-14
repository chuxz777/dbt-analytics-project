-- Analysis: Monthly revenue trends
-- Aggregates order data by month for trend analysis

with orders as (
    select * from {{ ref('fct_orders') }}
),

monthly_revenue as (
    select
        date_trunc('month', order_date) as order_month,
        count(*) as order_count,
        count(distinct customer_id) as unique_customers,
        sum(order_amount) as total_revenue,
        avg(order_amount) as avg_order_value,
        min(order_amount) as min_order_value,
        max(order_amount) as max_order_value
    from orders
    group by 1
    order by 1 desc
)

select *
from monthly_revenue
