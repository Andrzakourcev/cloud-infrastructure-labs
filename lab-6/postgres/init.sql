\getenv app_password DB_APP_PASSWORD
\getenv read_password DB_READ_PASSWORD
\getenv replication_password DB_REPL_PASSWORD
\getenv monitor_password DB_MONITOR_PASSWORD

BEGIN;

CREATE ROLE techshop_app LOGIN PASSWORD :'app_password';
CREATE ROLE techshop_reader LOGIN PASSWORD :'read_password';
CREATE ROLE techshop_repl LOGIN REPLICATION PASSWORD :'replication_password';
CREATE ROLE techshop_monitor LOGIN PASSWORD :'monitor_password';
GRANT pg_monitor TO techshop_monitor;

CREATE TABLE products (
    id text PRIMARY KEY,
    category text NOT NULL,
    name text NOT NULL,
    detail text NOT NULL,
    price integer NOT NULL CHECK (price > 0),
    illustration text NOT NULL,
    display_order integer NOT NULL UNIQUE
);

CREATE TABLE orders (
    order_id text PRIMARY KEY,
    product_id text NOT NULL REFERENCES products (id),
    product_name text NOT NULL,
    quantity smallint NOT NULL CHECK (quantity BETWEEN 1 AND 9),
    amount_eur integer NOT NULL CHECK (amount_eur > 0),
    status text NOT NULL DEFAULT 'created',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX orders_recent_idx ON orders (created_at DESC, order_id DESC);

INSERT INTO products (id, category, name, detail, price, illustration, display_order) VALUES
    ('pulse-75', 'Клавиатура', 'Pulse 75', 'Механическая · Компактная раскладка', 69, 'keyboard', 1),
    ('glide-pro', 'Мышь', 'Glide Pro', 'Беспроводная · Лёгкий корпус', 39, 'mouse', 2),
    ('orbit-h7', 'Гарнитура', 'Orbit H7', 'Накладная · Съёмный микрофон', 59, 'headset', 3);

REVOKE CONNECT ON DATABASE techshop FROM PUBLIC;
GRANT CONNECT ON DATABASE techshop TO techshop_app, techshop_reader, techshop_monitor;
GRANT USAGE ON SCHEMA public TO techshop_app, techshop_reader;
GRANT SELECT ON products, orders TO techshop_app, techshop_reader;
GRANT INSERT ON orders TO techshop_app;

COMMIT;
