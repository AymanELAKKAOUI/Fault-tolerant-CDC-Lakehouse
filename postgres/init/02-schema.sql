-- Operational (OLTP) schema of the shop. Runs once, on pg1, at initialisation.
-- Conventions:
--   * money is stored as integer cents (Debezium sends decimals as binary or lossy doubles)
--   * timestamps are TIMESTAMP (UTC, no time zone): with time.precision.mode=connect Debezium sends them
--     as Kafka Connect timestamps, which the Iceberg sink maps to timestamptz
--   * run_id marks rows written by the generator (NULL for the Online Retail II history)
--   * customers.state holds the customer's COUNTRY (Online Retail II has no finer region)

CREATE TABLE customers (
    customer_id        text PRIMARY KEY,
    customer_unique_id text NOT NULL,
    city               text,
    state              text,
    zip_prefix         text,
    created_at         timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    run_id             text
);

CREATE TABLE products (
    product_id       text PRIMARY KEY,           -- the retailer's StockCode
    description      text,
    category         text NOT NULL DEFAULT 'unknown',
    weight_g         integer,
    list_price_cents bigint NOT NULL,
    stock            integer NOT NULL DEFAULT 0 CHECK (stock >= 0),
    updated_at       timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);

CREATE TABLE orders (
    order_id              text PRIMARY KEY,
    customer_id           text NOT NULL REFERENCES customers (customer_id),
    status                text NOT NULL,
    purchased_at          timestamp NOT NULL,
    approved_at           timestamp,
    delivered_at          timestamp,
    estimated_delivery_at timestamp,
    total_cents           bigint NOT NULL DEFAULT 0,
    item_count            integer NOT NULL DEFAULT 0,
    updated_at            timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    run_id                text
);
CREATE INDEX orders_customer_idx ON orders (customer_id);
CREATE INDEX orders_status_idx ON orders (status) WHERE status IN ('created', 'approved', 'shipped');

CREATE TABLE order_items (
    order_id      text    NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    item_no       integer NOT NULL,
    product_id    text    NOT NULL REFERENCES products (product_id),
    seller_id     text,                                  -- NULL: a single retailer
    quantity      integer NOT NULL DEFAULT 1 CHECK (quantity > 0),
    price_cents   bigint  NOT NULL,                      -- line amount = unit price x quantity
    freight_cents bigint  NOT NULL DEFAULT 0,
    PRIMARY KEY (order_id, item_no)
);

-- The site's access log ("page views"), generated: Online Retail II has no web traffic.
CREATE TABLE page_views (
    view_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id  text      NOT NULL,
    customer_id text,
    product_id  text,
    page        text      NOT NULL,
    referrer    text,
    device      text,
    viewed_at   timestamp NOT NULL,
    run_id      text
);
CREATE INDEX page_views_viewed_at_idx ON page_views (viewed_at);

-- Debezium reads these five tables through one publication (publication.autocreate.mode=disabled).
CREATE PUBLICATION dbz_publication FOR TABLE customers, products, orders, order_items, page_views;

GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
