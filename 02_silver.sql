-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 Silver: clean, check, keep the latest version
-- MAGIC
-- MAGIC **Silver = opening and checking the parcels.** The result is one clean, typed row per order: the latest version. Anything unclear goes to **quarantine** with a reason. Nothing is guessed, and nothing is lost.
-- MAGIC
-- MAGIC Silver only processes **new** batches: those after its bookmark in `pipeline_state`.
-- MAGIC
-- MAGIC | Step | What it does | Failures handled |
-- MAGIC |---|---|---|
-- MAGIC | 1 | Which batches are new? | |
-- MAGIC | 2 | Turn text into real types, and label each line | |
-- MAGIC | 3 | Bad lines go to quarantine | missing keys, malformed values |
-- MAGIC | 4 | Keep only the latest version of each order | old and new versions |
-- MAGIC | 5 | Find conflicts (different rows, same sequence) | conflicts |
-- MAGIC | 6 | Collapse exact duplicates | duplicates |
-- MAGIC | 7 | Find conflicts with what silver already has | same sequence, other value |
-- MAGIC | 8 | Drop anything not newer than silver | late old versions |
-- MAGIC | 9 | Check the customer exists | unknown customer |
-- MAGIC | 10 | Order-level problems go to quarantine | |
-- MAGIC | 11 | Take back quarantined orders whose customer has arrived | recovery |
-- MAGIC | 12 | Save the final list of changes | |
-- MAGIC | 13 | MERGE into silver | cancelled orders |
-- MAGIC | 14 | Close quarantine rows that are now fixed | nothing stuck forever |
-- MAGIC | 15 | Checks: stop if anything is wrong | |
-- MAGIC | 16 | Move the bookmark, **only after the checks pass** | safe rerun |
-- MAGIC
-- MAGIC Steps 2 to 11 create **views**. A view is a saved query: it holds no data, and runs each time you read it.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA medallion_learning;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 1: which batches are new?
-- MAGIC
-- MAGIC Everything after the bookmark, up to the newest batch in the file log. It's saved as a **table**, so it can't change while this notebook runs.

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_run AS
SELECT p.last_batch_id                                      AS from_batch,
       (SELECT COALESCE(MAX(batch_id), 0) FROM file_log)    AS to_batch
FROM pipeline_state p
WHERE p.layer = 'silver';

-- COMMAND ----------

SELECT * FROM silver_run;
-- Round 1: 0 -> 1    Round 2: 1 -> 2    Round 3: 2 -> 2 (nothing new)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 2: turn text into real types, and label each line
-- MAGIC
-- MAGIC `try_cast` converts text to a number or date and returns **NULL** instead of an error when it can't (for example `'12x.50'`). Each line gets a label:
-- MAGIC - **MISSING_KEYS**: no `order_id` or no `source_sequence`
-- MAGIC - **MALFORMED_VALUE**: a value was there, but couldn't be converted
-- MAGIC - **OK**

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step2_typed AS
SELECT b.file_name, b.line_no, b.batch_id,
       try_cast(b.order_id        AS BIGINT)        AS order_id,
       try_cast(b.customer_id     AS BIGINT)        AS customer_id,
       try_cast(b.amount          AS DECIMAL(18,2)) AS amount,
       try_cast(b.source_sequence AS BIGINT)        AS source_sequence,
       upper(trim(b.op))                            AS op,
       CASE
         WHEN b.order_id IS NULL OR b.source_sequence IS NULL THEN 'MISSING_KEYS'
         WHEN try_cast(b.order_id AS BIGINT) IS NULL
           OR try_cast(b.source_sequence AS BIGINT) IS NULL
           OR (b.customer_id IS NOT NULL AND try_cast(b.customer_id AS BIGINT) IS NULL)
           OR (b.amount      IS NOT NULL AND try_cast(b.amount AS DECIMAL(18,2)) IS NULL)
           OR upper(trim(b.op)) NOT IN ('UPSERT', 'DELETE')
           OR b.op IS NULL
           THEN 'MALFORMED_VALUE'
         ELSE 'OK'
       END AS row_status,
       to_json(named_struct('order_id', b.order_id, 'customer_id', b.customer_id, 'amount', b.amount,
                            'source_sequence', b.source_sequence, 'op', b.op)) AS raw_row
FROM bronze_orders b
CROSS JOIN silver_run r
WHERE b.batch_id > r.from_batch AND b.batch_id <= r.to_batch;

-- COMMAND ----------

SELECT * FROM step2_typed ORDER BY file_name, line_no;
-- Round 1: lines 12, 13 = MISSING_KEYS, line 14 = MALFORMED_VALUE ('12x.50'), the rest OK

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 3: bad lines go to quarantine
-- MAGIC
-- MAGIC Matched on **file + line**, so the same bad line is never quarantined twice, even if this step runs again.

-- COMMAND ----------

MERGE INTO quarantine_orders q
USING (SELECT * FROM step2_typed WHERE row_status <> 'OK') s
ON q.source_file = s.file_name AND q.source_line = s.line_no
WHEN NOT MATCHED THEN INSERT
    (source_file, source_line, order_id, customer_id, amount, source_sequence, op,
     reason, status, raw_row, detected_at, resolved_at)
VALUES
    (s.file_name, s.line_no, s.order_id, s.customer_id, s.amount, s.source_sequence, s.op,
     s.row_status, 'PENDING', s.raw_row, current_timestamp(), NULL);

-- COMMAND ----------

SELECT source_file, source_line, reason, status, raw_row FROM quarantine_orders ORDER BY source_file, source_line;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 4: keep only the latest version of each order
-- MAGIC
-- MAGIC `DENSE_RANK` numbers each order's versions from newest (1) to oldest. We keep rank 1.
-- MAGIC
-- MAGIC Why `DENSE_RANK` and not `ROW_NUMBER`? If two lines share the newest sequence, `DENSE_RANK` gives **both** rank 1, so step 5 can see the conflict. `ROW_NUMBER` would silently pick one of them.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step4_latest AS
SELECT * FROM (
    SELECT *, DENSE_RANK() OVER (PARTITION BY order_id ORDER BY source_sequence DESC) AS version_rank
    FROM step2_typed
    WHERE row_status = 'OK'
) WHERE version_rank = 1;

-- COMMAND ----------

SELECT order_id, customer_id, amount, source_sequence, op FROM step4_latest ORDER BY order_id;
-- Round 1: order 2 shows only 350 (seq 1008). Order 5 shows TWO rows at 1009 (not 600 at 1005).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 5: find conflicts
-- MAGIC
-- MAGIC A conflict is an order whose newest lines **disagree** (different customer, amount or operation). We don't guess which one is right.
-- MAGIC
-- MAGIC `named_struct` packs the columns into one value, so `COUNT(DISTINCT ...)` compares whole rows. It's used because `COUNT(DISTINCT a, b, c)` skips rows that contain a NULL.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step5_conflicts AS
SELECT order_id, MAX(source_sequence) AS source_sequence
FROM step4_latest
GROUP BY order_id
HAVING COUNT(DISTINCT named_struct('customer_id', customer_id, 'amount', amount, 'op', op)) > 1;

-- COMMAND ----------

SELECT * FROM step5_conflicts;
-- Round 1: order 5 (seq 1009)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 6: collapse exact duplicates
-- MAGIC
-- MAGIC What's left after removing conflicts agrees with itself, so `DISTINCT` safely turns identical copies into one row.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step6_candidates AS
SELECT DISTINCT l.order_id, l.customer_id, l.amount, l.source_sequence, l.op
FROM step4_latest l
LEFT ANTI JOIN step5_conflicts c ON l.order_id = c.order_id;

-- COMMAND ----------

SELECT * FROM step6_candidates ORDER BY order_id;
-- Round 1: order 3 appears once (it was sent twice)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 7: conflicts with what silver already has
-- MAGIC
-- MAGIC A line with the **same sequence** as the silver row but **different values** is also a conflict. Same sequence should mean same data.
-- MAGIC
-- MAGIC `<=>` is "equal, treating two NULLs as equal". With a plain `=`, NULL = NULL isn't true.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step7_conflicts_with_silver AS
SELECT c.order_id, c.source_sequence
FROM step6_candidates c
JOIN silver_orders s
  ON c.order_id = s.order_id AND c.source_sequence = s.source_sequence
WHERE NOT (c.customer_id <=> s.customer_id
       AND c.amount      <=> s.amount
       AND c.op          <=> s.op);

-- COMMAND ----------

SELECT * FROM step7_conflicts_with_silver;
-- Round 2: order 3 (800 vs silver's 700, both seq 1003)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 8: drop anything that isn't newer than silver
-- MAGIC
-- MAGIC `LEFT ANTI JOIN` keeps the rows that have **no** match. Here, "no silver row with the same or a newer sequence". So a late, old version is dropped, and so is a line silver already has.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step8_newer AS
SELECT c.*
FROM step6_candidates c
LEFT ANTI JOIN silver_orders s
  ON c.order_id = s.order_id AND s.source_sequence >= c.source_sequence;

-- COMMAND ----------

SELECT * FROM step8_newer ORDER BY order_id;
-- Round 2: the old version of order 2 (seq 1001) is gone: silver already has 1008

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 9: check the customer exists
-- MAGIC
-- MAGIC A cancellation (`DELETE`) doesn't need a customer. Everything else does.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step9_valid AS
SELECT n.* FROM step8_newer n
WHERE n.op = 'DELETE'
   OR EXISTS (SELECT 1 FROM customers k WHERE k.customer_id = n.customer_id);

CREATE OR REPLACE TEMP VIEW step9_unknown_customer AS
SELECT n.* FROM step8_newer n
LEFT ANTI JOIN step9_valid v ON n.order_id = v.order_id;

-- COMMAND ----------

SELECT 'valid' AS kind, * FROM step9_valid
UNION ALL
SELECT 'unknown customer', * FROM step9_unknown_customer
ORDER BY order_id;
-- Round 1: order 7 (customer 106) is unknown
-- Round 2: orders 6 (customer 108) and 9 (customer 107) are unknown

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 10: order-level problems go to quarantine
-- MAGIC
-- MAGIC Conflicts and unknown customers are quarantined **per order**. If the order is already in quarantine, its row is only updated by a **newer** version.

-- COMMAND ----------

MERGE INTO quarantine_orders q
USING (
    SELECT order_id, CAST(NULL AS BIGINT) AS customer_id, CAST(NULL AS DECIMAL(18,2)) AS amount,
           source_sequence, CAST(NULL AS STRING) AS op, 'CONFLICTING_VERSIONS' AS reason
    FROM step5_conflicts
    UNION ALL
    SELECT order_id, NULL, NULL, source_sequence, NULL, 'CONFLICTING_VERSIONS'
    FROM step7_conflicts_with_silver
    UNION ALL
    SELECT order_id, customer_id, amount, source_sequence, op, 'CUSTOMER_NOT_FOUND'
    FROM step9_unknown_customer
) s
ON q.order_id = s.order_id AND q.reason IN ('CONFLICTING_VERSIONS', 'CUSTOMER_NOT_FOUND')
WHEN MATCHED AND s.source_sequence > q.source_sequence THEN UPDATE SET
    q.customer_id = s.customer_id, q.amount = s.amount, q.source_sequence = s.source_sequence,
    q.op = s.op, q.reason = s.reason, q.status = 'PENDING',
    q.detected_at = current_timestamp(), q.resolved_at = NULL
WHEN NOT MATCHED THEN INSERT
    (source_file, source_line, order_id, customer_id, amount, source_sequence, op,
     reason, status, raw_row, detected_at, resolved_at)
VALUES
    (NULL, NULL, s.order_id, s.customer_id, s.amount, s.source_sequence, s.op,
     s.reason, 'PENDING', NULL, current_timestamp(), NULL);

-- COMMAND ----------

SELECT order_id, reason, status, source_sequence FROM quarantine_orders ORDER BY order_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 11: take back quarantined orders whose customer has arrived
-- MAGIC
-- MAGIC This is how order 7 recovers in round 2: Meena (106) arrived with the second file.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW step11_recovered AS
SELECT q.order_id, q.customer_id, q.amount, q.source_sequence, q.op
FROM quarantine_orders q
WHERE q.status = 'PENDING'
  AND q.reason = 'CUSTOMER_NOT_FOUND'
  AND EXISTS (SELECT 1 FROM customers k WHERE k.customer_id = q.customer_id);

-- COMMAND ----------

SELECT * FROM step11_recovered;
-- Round 1: none    Round 2: order 7

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 12: save the final list of changes
-- MAGIC
-- MAGIC New valid rows plus recovered rows, the newest per order. It's saved as a **table** before the MERGE, because the views above read `silver_orders`, and the MERGE is about to change it. Reading them afterwards would give a different answer.

-- COMMAND ----------

CREATE OR REPLACE TABLE silver_changes AS
SELECT order_id, customer_id, amount, source_sequence, op FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY source_sequence DESC) AS rn
    FROM (SELECT * FROM step9_valid UNION ALL SELECT * FROM step11_recovered)
) WHERE rn = 1;

-- COMMAND ----------

SELECT * FROM silver_changes ORDER BY order_id;
-- Round 1: orders 1, 2, 3, 4, 6    Round 2: order 4 (DELETE) and order 7 (recovered)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 13: MERGE into silver
-- MAGIC
-- MAGIC - A **new** order is inserted.
-- MAGIC - An existing order is updated **only if the incoming sequence is newer**.
-- MAGIC - A **DELETE** keeps the row, marked `is_deleted = true`, with its sequence. That's why an older version arriving later can't bring the order back.

-- COMMAND ----------

MERGE INTO silver_orders t
USING silver_changes s
ON t.order_id = s.order_id
WHEN MATCHED AND s.source_sequence > t.source_sequence THEN UPDATE SET
    t.customer_id = s.customer_id, t.amount = s.amount, t.source_sequence = s.source_sequence,
    t.op = s.op, t.is_deleted = (s.op = 'DELETE'), t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount, source_sequence, op, is_deleted, updated_at)
VALUES (s.order_id, s.customer_id, s.amount, s.source_sequence, s.op, s.op = 'DELETE', current_timestamp());

-- COMMAND ----------

SELECT * FROM silver_orders ORDER BY order_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 14: close quarantine rows that are now fixed
-- MAGIC
-- MAGIC - **SUPERSEDED:** silver already has a newer version of that order.
-- MAGIC - **RESOLVED:** this exact version made it into silver (its customer arrived).

-- COMMAND ----------

MERGE INTO quarantine_orders q
USING silver_orders s
ON q.order_id = s.order_id AND q.reason IN ('CONFLICTING_VERSIONS', 'CUSTOMER_NOT_FOUND')
WHEN MATCHED AND q.status = 'PENDING' AND s.source_sequence > q.source_sequence THEN UPDATE SET
    q.status = 'SUPERSEDED', q.resolved_at = current_timestamp()
WHEN MATCHED AND q.status = 'PENDING' AND q.reason = 'CUSTOMER_NOT_FOUND'
     AND s.source_sequence = q.source_sequence THEN UPDATE SET
    q.status = 'RESOLVED', q.resolved_at = current_timestamp();

-- COMMAND ----------

SELECT order_id, source_file, source_line, reason, status FROM quarantine_orders ORDER BY status, order_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 15: checks
-- MAGIC
-- MAGIC If any check fails, `raise_error` **stops the notebook here**, before step 16. The bookmark doesn't move, so the next run processes the same batches again. All the steps above are safe to repeat.

-- COMMAND ----------

SELECT
  -- Nothing lost: every good order in the processed batches is in silver or in quarantine
  CASE WHEN (SELECT COUNT(DISTINCT b.order_id)
             FROM (SELECT try_cast(order_id AS BIGINT) AS order_id FROM bronze_orders
                   WHERE batch_id <= (SELECT to_batch FROM silver_run)
                     AND try_cast(order_id AS BIGINT) IS NOT NULL) b
             WHERE NOT EXISTS (SELECT 1 FROM silver_orders s     WHERE s.order_id = b.order_id)
               AND NOT EXISTS (SELECT 1 FROM quarantine_orders q WHERE q.order_id = b.order_id)) = 0
       THEN 'OK' ELSE raise_error('Some orders were lost') END AS nothing_lost,

  -- One row per order in silver
  CASE WHEN (SELECT COUNT(*) FROM silver_orders) = (SELECT COUNT(DISTINCT order_id) FROM silver_orders)
       THEN 'OK' ELSE raise_error('Silver has duplicate orders') END AS one_row_per_order,

  -- Every bad line is in quarantine
  CASE WHEN (SELECT COUNT(*) FROM quarantine_orders WHERE source_file IS NOT NULL)
          = (SELECT COUNT(*) FROM bronze_orders
             WHERE batch_id <= (SELECT to_batch FROM silver_run)
               AND (order_id IS NULL OR source_sequence IS NULL
                    OR try_cast(order_id AS BIGINT) IS NULL
                    OR try_cast(source_sequence AS BIGINT) IS NULL
                    OR (customer_id IS NOT NULL AND try_cast(customer_id AS BIGINT) IS NULL)
                    OR (amount IS NOT NULL AND try_cast(amount AS DECIMAL(18,2)) IS NULL)
                    OR op IS NULL OR upper(trim(op)) NOT IN ('UPSERT', 'DELETE')))
       THEN 'OK' ELSE raise_error('Some bad lines are not in quarantine') END AS bad_lines_quarantined,

  -- Every active order belongs to a real customer
  CASE WHEN (SELECT COUNT(*) FROM silver_orders o
             WHERE NOT o.is_deleted
               AND NOT EXISTS (SELECT 1 FROM customers k WHERE k.customer_id = o.customer_id)) = 0
       THEN 'OK' ELSE raise_error('Silver has orders with unknown customers') END AS customers_exist;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 16: move the bookmark
-- MAGIC
-- MAGIC This is the **last** step, after the checks. If anything above failed, this line never runs.

-- COMMAND ----------

MERGE INTO pipeline_state t
USING silver_run r
ON t.layer = 'silver'
WHEN MATCHED THEN UPDATE SET t.last_batch_id = r.to_batch;

-- COMMAND ----------

SELECT * FROM pipeline_state;