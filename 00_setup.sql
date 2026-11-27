-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 Setup
-- MAGIC
-- MAGIC **Run this notebook once.** It creates every table and puts two sample files in a pretend "landing zone".
-- MAGIC
-- MAGIC Then run the layer notebooks in order: **01_bronze → 02_silver → 03_gold**.
-- MAGIC - **Round 1** loads `orders_day1.csv`.
-- MAGIC - **Round 2** (run the same three notebooks again) loads `orders_day2.csv`.
-- MAGIC - **Round 3** finds nothing new and changes nothing. That shows rerunning is safe.
-- MAGIC
-- MAGIC Everything lives in `workspace.medallion_learning`. `workspace` is the catalog Databricks Free Edition gives you.

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS medallion_learning;

-- COMMAND ----------

USE SCHEMA medallion_learning;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Start fresh
-- MAGIC Dropping the tables lets you rerun the whole exercise from the beginning.

-- COMMAND ----------

DROP TABLE IF EXISTS landing_files;
DROP TABLE IF EXISTS landing_customers;
DROP TABLE IF EXISTS file_log;
DROP TABLE IF EXISTS bronze_run;
DROP TABLE IF EXISTS bronze_orders;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS silver_run;
DROP TABLE IF EXISTS silver_changes;
DROP TABLE IF EXISTS silver_orders;
DROP TABLE IF EXISTS quarantine_orders;
DROP TABLE IF EXISTS pipeline_state;
DROP TABLE IF EXISTS gold_customer_revenue;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## The landing zone (where files arrive)
-- MAGIC
-- MAGIC In real life, files land in cloud storage and you read them with `read_files()`. Here, a table stands in for that storage, one row per line of each file.
-- MAGIC
-- MAGIC A CSV file is **all text**, so every column is a `STRING`, even amounts and numbers.

-- COMMAND ----------

CREATE OR REPLACE TABLE landing_files (
    file_name       STRING,
    line_no         INT,
    order_id        STRING,
    customer_id     STRING,
    amount          STRING,
    source_sequence STRING,
    op              STRING
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### File 1: `orders_day1.csv`
-- MAGIC Most of it is clean, but it contains problems on purpose. Each one is labelled.

-- COMMAND ----------

INSERT INTO landing_files VALUES
('orders_day1.csv',  1, '1',  '101', '500.00', '1001', 'UPSERT'),  -- a normal order
('orders_day1.csv',  2, '2',  '101', '300.00', '1002', 'UPSERT'),  -- order 2, OLD version ...
('orders_day1.csv',  3, '2',  '101', '350.00', '1008', 'UPSERT'),  -- ... and its NEW version (350 must win)
('orders_day1.csv',  4, '3',  '102', '700.00', '1003', 'UPSERT'),  -- order 3 ...
('orders_day1.csv',  5, '3',  '102', '700.00', '1003', 'UPSERT'),  -- ... sent twice, identical (keep one)
('orders_day1.csv',  6, '4',  '103', '200.00', '1004', 'UPSERT'),  -- a normal order (cancelled on day 2)
('orders_day1.csv',  7, '5',  '103', '600.00', '1005', 'UPSERT'),  -- order 5, old version ...
('orders_day1.csv',  8, '5',  '103', '650.00', '1009', 'UPSERT'),  -- ... then TWO DIFFERENT rows with the
('orders_day1.csv',  9, '5',  '104', '650.00', '1009', 'UPSERT'),  --     same sequence: don't guess, quarantine
('orders_day1.csv', 10, '6',  '103', '400.00', '1006', 'UPSERT'),  -- a normal order
('orders_day1.csv', 11, '7',  '106', '900.00', '1007', 'UPSERT'),  -- customer 106 doesn't exist yet
('orders_day1.csv', 12, NULL, '101', '100.00', '1010', 'UPSERT'),  -- no order_id
('orders_day1.csv', 13, '8',  '105', '250.00', NULL,   'UPSERT'),  -- no sequence
('orders_day1.csv', 14, '13', '103', '12x.50', '1014', 'UPSERT');  -- amount isn't a number

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### File 2: `orders_day2.csv`

-- COMMAND ----------

INSERT INTO landing_files VALUES
('orders_day2.csv', 1, '9', '107', '120.00', '1011', 'UPSERT'),  -- customer 107 doesn't exist
('orders_day2.csv', 2, '4', NULL,  NULL,     '1012', 'DELETE'),  -- order 4 is cancelled
('orders_day2.csv', 3, '6', '108', '400.00', '1013', 'UPSERT'),  -- NEWER version of order 6, but customer 108 is unknown
('orders_day2.csv', 4, '2', '101', '999.00', '1001', 'UPSERT'),  -- an OLD version of order 2 arriving late: ignore it
('orders_day2.csv', 5, '3', '102', '800.00', '1003', 'UPSERT');  -- same sequence as silver, different amount: conflict

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Customers, and which file they arrive with
-- MAGIC Meena (106) arrives with **day 2**, so order 7 from day 1 waits in quarantine until then.

-- COMMAND ----------

CREATE TABLE landing_customers (
    arrives_with_file STRING,
    customer_id       BIGINT,
    customer_name     STRING
);

INSERT INTO landing_customers VALUES
('orders_day1.csv', 101, 'Ravi'),
('orders_day1.csv', 102, 'Priya'),
('orders_day1.csv', 103, 'Arun'),
('orders_day1.csv', 104, 'Sneha'),
('orders_day1.csv', 105, 'Kiran'),
('orders_day2.csv', 106, 'Meena');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## The pipeline's tables

-- COMMAND ----------

-- Every file loaded into bronze, so the same file is never loaded twice
CREATE TABLE file_log (
    file_name STRING,
    batch_id  INT,         -- 1 for the first file, 2 for the second, ...
    row_count BIGINT,
    loaded_at TIMESTAMP
);

-- BRONZE: the raw lines exactly as received (all text), plus where they came from
CREATE TABLE bronze_orders (
    file_name       STRING,
    line_no         INT,
    batch_id        INT,
    order_id        STRING,
    customer_id     STRING,
    amount          STRING,
    source_sequence STRING,
    op              STRING,
    loaded_at       TIMESTAMP
);

-- Reference data: who our customers are
CREATE TABLE customers (
    customer_id   BIGINT,
    customer_name STRING
);

-- SILVER: one clean, typed row per order (the latest version)
CREATE TABLE silver_orders (
    order_id        BIGINT,
    customer_id     BIGINT,
    amount          DECIMAL(18,2),
    source_sequence BIGINT,
    op              STRING,
    is_deleted      BOOLEAN,   -- a cancelled order stays as a marker, so an old version can't bring it back
    updated_at      TIMESTAMP
);

-- QUARANTINE: everything that couldn't go to silver, with the reason
CREATE TABLE quarantine_orders (
    source_file     STRING,    -- filled for problems with a single raw line
    source_line     INT,
    order_id        BIGINT,
    customer_id     BIGINT,
    amount          DECIMAL(18,2),
    source_sequence BIGINT,
    op              STRING,
    reason          STRING,    -- MISSING_KEYS | MALFORMED_VALUE | CONFLICTING_VERSIONS | CUSTOMER_NOT_FOUND
    status          STRING,    -- PENDING | RESOLVED | SUPERSEDED
    raw_row         STRING,    -- the original text, for whoever fixes it
    detected_at     TIMESTAMP,
    resolved_at     TIMESTAMP
);

-- The bookmark: "silver has processed bronze up to batch N"
CREATE TABLE pipeline_state (
    layer         STRING,
    last_batch_id INT
);
INSERT INTO pipeline_state VALUES ('silver', 0);

-- COMMAND ----------

SHOW TABLES;