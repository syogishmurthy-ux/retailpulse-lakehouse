-- Source system: the product master as an operational database
CREATE TABLE products (
    product_id   TEXT PRIMARY KEY,
    product_name TEXT NOT NULL,
    category     TEXT NOT NULL,
    supplier_id  TEXT NOT NULL,
    unit_price   NUMERIC(10, 2) NOT NULL,
    updated_at   TIMESTAMP NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL makes Postgres log the whole old row on UPDATE/DELETE, so Debezium can send "before"
ALTER TABLE products REPLICA IDENTITY FULL;

-- Seed 200 products, matching the ids the generator uses
INSERT INTO products (product_id, product_name, category, supplier_id, unit_price)
SELECT
    'P' || lpad(product_number::text, 4, '0'),
    'Product ' || product_number,
    (ARRAY['grocery', 'dairy', 'beverages', 'personal_care', 'home_care', 'snacks'])[(product_number % 6) + 1],
    'V' || lpad(((product_number % 15) + 1)::text, 3, '0'),
    round((10 + random() * 890)::numeric, 2)
FROM generate_series(1, 200) AS product_number;
