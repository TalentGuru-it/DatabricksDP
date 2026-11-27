-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 Bronze: receive the next file
-- MAGIC
-- MAGIC **Bronze = the receiving room.** Lines are stored exactly as they arrived (as text), with the file name and line number. Nothing is cleaned here.
-- MAGIC
-- MAGIC Each time you run this notebook, the **next file** that hasn't been loaded yet "arrives".
-- MAGIC
-- MAGIC | Step | What it does |
-- MAGIC |---|---|
-- MAGIC | 1 | Find the next file that isn't in the file log |
-- MAGIC | 2 | Look at the file |
-- MAGIC | 3 | Write it in the file log, with a batch number |
-- MAGIC | 4 | Copy its lines into bronze, safely (never twice) |
-- MAGIC | 5 | Failure 1: the same file is delivered again |
-- MAGIC | 6 | Customers that arrive with this file |
-- MAGIC | 7 | Check: every line of every file is in bronze exactly once |

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA medallion_learning;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 1: which file arrives now?
-- MAGIC
-- MAGIC The next file is the first one in the landing zone that **isn't** in `file_log` yet.
-- MAGIC
-- MAGIC It's saved in a small table, `bronze_run`, so every step below works on the **same** file. Otherwise step 3 would add the file to the log, and the "next file" would suddenly change.

-- COMMAND ----------

CREATE OR REPLACE TABLE bronze_run AS
SELECT MIN(file_name) AS file_name
FROM landing_files
WHERE file_name NOT IN (SELECT file_name FROM file_log);

-- COMMAND ----------

SELECT * FROM bronze_run;
-- Round 1: orders_day1.csv    Round 2: orders_day2.csv    Round 3: NULL (nothing new)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 2: look at the file

-- COMMAND ----------

SELECT l.*
FROM landing_files l
JOIN bronze_run r ON l.file_name = r.file_name
ORDER BY l.line_no;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 3: write it in the file log
-- MAGIC
-- MAGIC The file gets the next **batch number**. Silver later uses batch numbers to know what's new.

-- COMMAND ----------

INSERT INTO file_log
SELECT r.file_name,
       (SELECT COALESCE(MAX(batch_id), 0) + 1 FROM file_log),
       (SELECT COUNT(*) FROM landing_files l WHERE l.file_name = r.file_name),
       current_timestamp()
FROM bronze_run r
WHERE r.file_name IS NOT NULL
  AND r.file_name NOT IN (SELECT file_name FROM file_log);

-- COMMAND ----------

SELECT * FROM file_log ORDER BY batch_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 4: copy the lines into bronze
-- MAGIC
-- MAGIC `MERGE` matches on **file name + line number**. A line that's already in bronze is skipped, so this step can be run again safely. If the job crashed halfway, a rerun adds only the missing lines.

-- COMMAND ----------

MERGE INTO bronze_orders t
USING (
    SELECT l.*, f.batch_id
    FROM landing_files l
    JOIN bronze_run r ON l.file_name = r.file_name
    JOIN file_log  f ON f.file_name = r.file_name
) s
ON t.file_name = s.file_name AND t.line_no = s.line_no
WHEN NOT MATCHED THEN INSERT
    (file_name, line_no, batch_id, order_id, customer_id, amount, source_sequence, op, loaded_at)
VALUES
    (s.file_name, s.line_no, s.batch_id, s.order_id, s.customer_id, s.amount, s.source_sequence, s.op,
     current_timestamp());

-- COMMAND ----------

SELECT file_name, COUNT(*) AS lines_in_bronze
FROM bronze_orders
GROUP BY file_name
ORDER BY file_name;
-- Round 1: orders_day1.csv = 14
-- Round 2: orders_day1.csv = 14, orders_day2.csv = 5

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 5: failure 1, the same file is delivered again
-- MAGIC
-- MAGIC Here we run **exactly the same MERGE** a second time, as if the source sent the file again. Bronze must not grow.

-- COMMAND ----------

MERGE INTO bronze_orders t
USING (
    SELECT l.*, f.batch_id
    FROM landing_files l
    JOIN bronze_run r ON l.file_name = r.file_name
    JOIN file_log  f ON f.file_name = r.file_name
) s
ON t.file_name = s.file_name AND t.line_no = s.line_no
WHEN NOT MATCHED THEN INSERT
    (file_name, line_no, batch_id, order_id, customer_id, amount, source_sequence, op, loaded_at)
VALUES
    (s.file_name, s.line_no, s.batch_id, s.order_id, s.customer_id, s.amount, s.source_sequence, s.op,
     current_timestamp());

-- COMMAND ----------

SELECT file_name, COUNT(*) AS lines_in_bronze
FROM bronze_orders
GROUP BY file_name
ORDER BY file_name;
-- Same numbers as step 4: nothing was added twice

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 6: customers that arrive with this file
-- MAGIC
-- MAGIC Customers are **reference data**: silver needs them to check that every order belongs to a real customer.

-- COMMAND ----------

MERGE INTO customers t
USING (
    SELECT c.customer_id, c.customer_name
    FROM landing_customers c
    JOIN bronze_run r ON c.arrives_with_file = r.file_name
) s
ON t.customer_id = s.customer_id
WHEN NOT MATCHED THEN INSERT (customer_id, customer_name) VALUES (s.customer_id, s.customer_name);

-- COMMAND ----------

SELECT * FROM customers ORDER BY customer_id;
-- Round 1: 101 to 105    Round 2: Meena (106) is added

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 7: check
-- MAGIC
-- MAGIC Every file in the log must have **all** its lines in bronze, **exactly once**. If not, `raise_error` stops the notebook, so silver never reads a half-loaded file.

-- COMMAND ----------

SELECT CASE
         WHEN (SELECT COUNT(*) FROM file_log f
               WHERE f.row_count <> (SELECT COUNT(*) FROM bronze_orders b WHERE b.file_name = f.file_name)) = 0
          AND (SELECT COUNT(*) FROM bronze_orders)
            = (SELECT COUNT(*) FROM (SELECT DISTINCT file_name, line_no FROM bronze_orders))
         THEN 'PASS: every file is fully in bronze, every line exactly once'
         ELSE raise_error('Bronze is incomplete or has duplicate lines')
       END AS bronze_check;