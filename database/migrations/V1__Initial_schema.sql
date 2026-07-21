-- ============================================================
-- V1: Initial schema
-- E-Commerce OLTP tables: customers, products, categories,
-- warehouses, inventory, orders, order_items.
--
-- Flyway migration — this file is applied once and then never
-- edited again. Future schema changes go in new V2__*.sql,
-- V3__*.sql files, not by modifying this one.
-- ============================================================
-- ------------------------------------------------------------
-- Reference / dimension-like operational tables
-- ------------------------------------------------------------

CREATE TABLE categories (
    category_id     SERIAL PRIMARY KEY,
    category_name   VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE warehouses (
    warehouse_id    SERIAL PRIMARY KEY,
    warehouse_name  VARCHAR(100) NOT NULL,
    city            VARCHAR(100),
    region          VARCHAR(100),
    country         VARCHAR(100)
);

-- ------------------------------------------------------------
-- Core entities
-- ------------------------------------------------------------

CREATE TABLE customers (
    customer_id     BIGSERIAL PRIMARY KEY,
    first_name      VARCHAR(100) NOT NULL,
    last_name       VARCHAR(100) NOT NULL,
    email           VARCHAR(255) NOT NULL UNIQUE,
    phone           VARCHAR(30),
    address_line1   VARCHAR(255),
    city            VARCHAR(100),
    region          VARCHAR(100),
    postal_code     VARCHAR(20),
    country         VARCHAR(100),
    signup_date     TIMESTAMP NOT NULL DEFAULT now(),
    created_at      TIMESTAMP NOT NULL DEFAULT now(),
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE products (
    product_id      BIGSERIAL PRIMARY KEY,
    product_name    VARCHAR(255) NOT NULL,
    category_id     INT NOT NULL REFERENCES categories(category_id),
    sku             VARCHAR(50) NOT NULL UNIQUE,
    price           NUMERIC(10,2) NOT NULL CHECK (price >= 0),
    cost            NUMERIC(10,2) NOT NULL CHECK (cost >= 0),
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP NOT NULL DEFAULT now(),
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE inventory (
    product_id      BIGINT NOT NULL REFERENCES products(product_id),
    warehouse_id    INT NOT NULL REFERENCES warehouses(warehouse_id),
    stock_level     INT NOT NULL CHECK (stock_level >= 0),
    reorder_point   INT NOT NULL DEFAULT 20,
    updated_at      TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (product_id, warehouse_id)
);

-- ------------------------------------------------------------
-- Transactional tables
-- ------------------------------------------------------------

CREATE TYPE order_status AS ENUM (
    'pending', 'processing', 'shipped', 'delivered', 'returned', 'cancelled'
);

CREATE TABLE orders (
    order_id        BIGSERIAL PRIMARY KEY,
    customer_id     BIGINT NOT NULL REFERENCES customers(customer_id),
    warehouse_id    INT NOT NULL REFERENCES warehouses(warehouse_id),
    order_date      TIMESTAMP NOT NULL DEFAULT now(),
    status          order_status NOT NULL DEFAULT 'pending',
    shipped_date    TIMESTAMP,
    delivered_date  TIMESTAMP,
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
    order_item_id   BIGSERIAL PRIMARY KEY,
    order_id        BIGINT NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_id      BIGINT NOT NULL REFERENCES products(product_id),
    quantity        INT NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10,2) NOT NULL CHECK (unit_price >= 0)
);

-- ------------------------------------------------------------
-- Indexes (support both OLTP access patterns and batch extraction)
-- ------------------------------------------------------------

CREATE INDEX idx_orders_customer_id   ON orders(customer_id);
CREATE INDEX idx_orders_order_date    ON orders(order_date);
CREATE INDEX idx_orders_updated_at    ON orders(updated_at);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
CREATE INDEX idx_order_items_product  ON order_items(product_id);
CREATE INDEX idx_products_category    ON products(category_id);
CREATE INDEX idx_products_updated_at  ON products(updated_at);
CREATE INDEX idx_customers_updated_at ON customers(updated_at);
CREATE INDEX idx_inventory_updated_at ON inventory(updated_at);

-- ------------------------------------------------------------
-- Trigger: auto-maintain updated_at on any row change
-- (This is what makes incremental/batch extraction realistic —
--  a downstream job can filter WHERE updated_at > last_run_ts)
-- ------------------------------------------------------------

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customers_updated_at
    BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER trg_products_updated_at
    BEFORE UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER trg_orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER trg_inventory_updated_at
    BEFORE UPDATE ON inventory
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
