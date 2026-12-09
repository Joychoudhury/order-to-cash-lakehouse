-- Reference mart: revenue as the SHOP database sees it.
-- Week 5: build fct_order_to_cash + recon_shop_vs_psp next to it, using PSP events as
-- the source of truth for money, and compare the two numbers on a dashboard.
select
    order_date,
    currency,
    count(*)                                                       as orders,
    count(*) filter (where status in ('paid', 'shipped'))          as paid_orders,
    sum(total_amount) filter (where status in ('paid', 'shipped')) as gross_revenue,
    sum(total_amount) filter (where status = 'refunded')           as refunded_amount
from {{ ref('stg_orders') }}
group by 1, 2
