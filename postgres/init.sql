-- Source schema for the CDC demo. wal_level=logical is set on the server command line.

-- TIMESTAMP (no tz) + time.precision.mode=connect => epoch millis in the events.
CREATE TABLE customers (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT        NOT NULL,
    email       TEXT        NOT NULL,
    country     CHAR(2)     NOT NULL,
    updated_at  TIMESTAMP   NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id           BIGSERIAL PRIMARY KEY,
    customer_id  BIGINT        NOT NULL REFERENCES customers (id),
    status       TEXT          NOT NULL,
    amount       NUMERIC(12,2) NOT NULL,
    updated_at   TIMESTAMP     NOT NULL DEFAULT now()
);

-- Full before-images for updates and deletes (Debezium "before" field).
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders    REPLICA IDENTITY FULL;

-- Publication used by the pgoutput plugin (connector uses publication.autocreate.mode=disabled).
CREATE PUBLICATION dbz_shop FOR TABLE customers, orders;

INSERT INTO customers (name, email, country) VALUES
    ('Asha Rao',  'asha@example.com', 'IN'),
    ('Ben Ortiz', 'ben@example.com',  'US');

INSERT INTO orders (customer_id, status, amount) VALUES
    (1, 'NEW', 49.90),
    (2, 'NEW', 15.00);
