-- OLTP schema for the simulated shop. Debezium streams every change from these tables.

CREATE TABLE customers (
    customer_id  BIGSERIAL PRIMARY KEY,
    email        TEXT        NOT NULL UNIQUE,
    full_name    TEXT        NOT NULL,
    city         TEXT        NOT NULL,
    tier         TEXT        NOT NULL DEFAULT 'standard' CHECK (tier IN ('standard', 'gold', 'platinum')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
    product_id   BIGSERIAL PRIMARY KEY,
    sku          TEXT          NOT NULL UNIQUE,
    name         TEXT          NOT NULL,
    category     TEXT          NOT NULL,
    unit_price   NUMERIC(12,2) NOT NULL CHECK (unit_price > 0),
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    order_id     BIGSERIAL PRIMARY KEY,
    customer_id  BIGINT        NOT NULL REFERENCES customers (customer_id),
    status       TEXT          NOT NULL CHECK (status IN ('pending', 'paid', 'payment_failed', 'shipped', 'refunded', 'cancelled')),
    currency     TEXT          NOT NULL DEFAULT 'INR',
    total_amount NUMERIC(12,2) NOT NULL,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
    order_id     BIGINT        NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    line_no      INT           NOT NULL,
    product_id   BIGINT        NOT NULL REFERENCES products (product_id),
    quantity     INT           NOT NULL CHECK (quantity > 0),
    unit_price   NUMERIC(12,2) NOT NULL,
    PRIMARY KEY (order_id, line_no)
);

CREATE TABLE payments (
    payment_id    UUID          PRIMARY KEY,
    order_id      BIGINT        NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    psp_reference TEXT          NOT NULL UNIQUE,
    amount        NUMERIC(12,2) NOT NULL,
    status        TEXT          NOT NULL CHECK (status IN ('authorized', 'captured', 'failed')),
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE refunds (
    refund_id    UUID          PRIMARY KEY,
    order_id     BIGINT        NOT NULL REFERENCES orders (order_id),
    payment_id   UUID          NOT NULL REFERENCES payments (payment_id),
    amount       NUMERIC(12,2) NOT NULL,
    reason       TEXT          NOT NULL,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- FULL replica identity puts the complete "before" row into update/delete events,
-- which you need for SCD2 and for handling hard deletes downstream.
ALTER TABLE customers   REPLICA IDENTITY FULL;
ALTER TABLE products    REPLICA IDENTITY FULL;
ALTER TABLE orders      REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;
ALTER TABLE payments    REPLICA IDENTITY FULL;
ALTER TABLE refunds     REPLICA IDENTITY FULL;
