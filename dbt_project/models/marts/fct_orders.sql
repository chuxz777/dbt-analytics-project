with orders as (
    select * from {{ ref('stg_orders') }}
),

customers as (
    select * from {{ ref('stg_customers') }}
),

orders_enriched as (
    select
        orders.order_id,
        orders.customer_id,
        customers.first_name,
        customers.last_name,
        customers.email,
        orders.order_date,
        orders.order_status,
        orders.order_amount,
        orders.currency
    from orders
    left join customers using (customer_id)
)

select * from orders_enriched
