select
    order_id,
    customer_id,
    status,
    currency,
    total_amount,
    created_at,
    updated_at,
    cast(created_at as date) as order_date
from {{ source('silver', 'orders') }}
