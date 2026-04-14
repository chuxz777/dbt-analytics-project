{% snapshot snap_orders %}

{{
    config(
      target_schema='snapshots',
      unique_key='order_id',
      strategy='check',
      check_cols=['status', 'amount'],
      invalidate_hard_deletes=True
    )
}}

select
    id as order_id,
    customer_id,
    order_date,
    status,
    amount
from {{ source('raw', 'orders') }}

{% endsnapshot %}
