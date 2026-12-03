-- Databases of the local end-to-end environment (compose.e2e.yaml): the
-- source database of the journeys and the database of the Hive metastore.
-- Throwaway credentials for local use only.
CREATE DATABASE source;
CREATE USER 'source'@'%' IDENTIFIED BY 'source';
GRANT ALL ON source.* TO 'source'@'%';

CREATE DATABASE metastore;
CREATE USER 'hive'@'%' IDENTIFIED BY 'hive';
GRANT ALL ON metastore.* TO 'hive'@'%';

CREATE TABLE source.orders (
    order_id INT NOT NULL PRIMARY KEY,
    customer VARCHAR(64) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    updated_at DATETIME NOT NULL
);
INSERT INTO source.orders VALUES
    (1, 'alpha', 10.50, '2026-01-01 10:00:00'),
    (2, 'beta', 20.00, '2026-01-02 11:00:00'),
    (3, 'gamma', 30.25, '2026-01-03 12:00:00');
