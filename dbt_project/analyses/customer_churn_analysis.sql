-- Analysis: Customer churn risk assessment
-- Identifies customers who haven't ordered in the last 90 days

with customer_metrics as (
    select * from {{ ref('dim_customers') }}
),

churn_risk as (
    select
        customer_id,
        first_name,
        last_name,
        email,
        total_orders,
        total_amount,
        last_order_date,
        date_diff('day', last_order_date, current_date) as days_since_last_order
    from customer_metrics
    where last_order_date is not null
      and date_diff('day', last_order_date, current_date) > 90
    order by total_amount desc
)

select *
from churn_risk
