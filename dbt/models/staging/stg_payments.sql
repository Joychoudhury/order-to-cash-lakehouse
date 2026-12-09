select
    payment_id,
    order_id,
    psp_reference,
    amount,
    status,
    created_at,
    updated_at
from {{ source('silver', 'payments') }}
