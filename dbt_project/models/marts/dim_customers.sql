with customers as (
    select * from {{ ref('stg_customers') }}
),

customer_orders as (
    select * from {{ ref('int_orders__customer_totals') }}
),

customer_enriched as (
    select
        customers.customer_id,
        customers.first_name,
        customers.last_name,
        customers.email,
        customers.signup_date,
        customers.status,
        coalesce(customer_orders.total_orders, 0) as total_orders,
        coalesce(customer_orders.total_amount, 0) as total_amount,
        customer_orders.first_order_date,
        customer_orders.last_order_date,
        coalesce(customer_orders.avg_order_amount, 0) as avg_order_amount
    from customers
    left join customer_orders using (customer_id)
)

select * from customer_enriched
