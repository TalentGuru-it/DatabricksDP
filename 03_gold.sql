-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 Gold: business-ready numbers, checked
-- MAGIC
-- MAGIC **Gold = the shop display.** It's shaped for the people who use it: revenue per customer, ready for a dashboard.
-- MAGIC
-- MAGIC Gold is **rebuilt from silver** every time. That's simple, and always consistent with silver.
-- MAGIC
-- MAGIC | Step | What it does |
-- MAGIC |---|---|
-- MAGIC | 1 | Build revenue per customer |
-- MAGIC | 2 | Look at it |
-- MAGIC | 3 | Reconcile customer by customer: gold vs silver |
-- MAGIC | 4 | Checks: stop if anything is wrong |
-- MAGIC | 5 | Compare with the expected results for this round |

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA medallion_learning;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 1: build revenue per customer
-- MAGIC
-- MAGIC - Starts from **every customer** (`LEFT JOIN`), so customers with no orders show 0.
-- MAGIC - Cancelled orders (`is_deleted`) don't count.
-- MAGIC - `orders_with_open_issues` counts this customer's orders that also have a **pending** problem in quarantine. For example, a newer version of the order is waiting for an unknown customer.
-- MAGIC - The quarantine list uses `DISTINCT`, so an order with two quarantine rows isn't counted twice.
-- MAGIC
-- MAGIC `CREATE OR REPLACE TABLE` is all-or-nothing: readers see the old table or the new one, never half of it.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_customer_revenue AS
WITH open_issues AS (
    SELECT DISTINCT order_id
    FROM quarantine_orders
    WHERE status = 'PENDING' AND order_id IS NOT NULL
),
active_orders AS (
    SELECT o.order_id, o.customer_id, o.amount,
           CASE WHEN i.order_id IS NOT NULL THEN 1 ELSE 0 END AS has_open_issue
    FROM silver_orders o
    LEFT JOIN open_issues i ON o.order_id = i.order_id
    WHERE NOT o.is_deleted
)
SELECT k.customer_id,
       k.customer_name,
       COUNT(a.order_id)                                 AS order_count,
       CAST(COALESCE(SUM(a.amount), 0) AS DECIMAL(18,2)) AS total_revenue,
       COALESCE(SUM(a.has_open_issue), 0)                AS orders_with_open_issues
FROM customers k
LEFT JOIN active_orders a ON a.customer_id = k.customer_id
GROUP BY k.customer_id, k.customer_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 2: look at it

-- COMMAND ----------

SELECT * FROM gold_customer_revenue ORDER BY customer_id;
-- Round 1: Ravi 850 (orders 1, 2), Priya 700 (order 3), Arun 600 (orders 4, 6), Sneha 0, Kiran 0
-- Round 2: Ravi 850, Priya 700 (1 open issue: order 3 conflict), Arun 400 (order 4 cancelled;
--          1 open issue: a newer order 6 waits for customer 108), Meena 900 (order 7), Sneha 0, Kiran 0

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 3: reconcile customer by customer
-- MAGIC
-- MAGIC This recomputes each customer's revenue **directly from silver** and compares it with gold. Any row returned is a mismatch.
-- MAGIC
-- MAGIC Comparing **per customer**, not just the grand total, matters: +10 for one customer and −10 for another gives the right total but wrong numbers.
-- MAGIC
-- MAGIC A customer with no orders has no row in `expected` but a 0 row in gold, so both sides treat "no orders" as 0. Otherwise Sneha and Kiran would show up as false mismatches.

-- COMMAND ----------

WITH expected AS (
    SELECT customer_id, SUM(amount) AS revenue
    FROM silver_orders
    WHERE is_deleted = false
    GROUP BY customer_id
),
actual AS (
    SELECT customer_id, total_revenue AS revenue
    FROM gold_customer_revenue
)
SELECT COALESCE(e.customer_id, a.customer_id) AS customer_id,
       e.revenue AS expected_revenue,
       a.revenue AS actual_revenue
FROM expected e
FULL OUTER JOIN actual a ON e.customer_id = a.customer_id
WHERE NOT (COALESCE(e.revenue, 0) <=> COALESCE(a.revenue, 0));
-- Expected: no rows

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 4: checks
-- MAGIC `raise_error` stops the notebook if anything is wrong, so nobody builds a report on bad numbers.

-- COMMAND ----------

SELECT
  -- the same reconciliation as step 3: must find no mismatches
  CASE WHEN (SELECT COUNT(*)
             FROM (SELECT customer_id, SUM(amount) AS revenue FROM silver_orders
                   WHERE is_deleted = false GROUP BY customer_id) e
             FULL OUTER JOIN gold_customer_revenue a ON e.customer_id = a.customer_id
             WHERE NOT (COALESCE(e.revenue, 0) <=> COALESCE(a.total_revenue, 0))) = 0
       THEN 'OK' ELSE raise_error('Gold does not match silver for some customers') END AS customers_match,

  -- one row per customer
  CASE WHEN (SELECT COUNT(*) FROM gold_customer_revenue)
          = (SELECT COUNT(DISTINCT customer_id) FROM gold_customer_revenue)
       THEN 'OK' ELSE raise_error('Gold has duplicate customers') END AS one_row_per_customer,

  -- every customer is in gold
  CASE WHEN (SELECT COUNT(*) FROM gold_customer_revenue) = (SELECT COUNT(*) FROM customers)
       THEN 'OK' ELSE raise_error('Some customers are missing from gold') END AS all_customers_present;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Step 5: compare with the expected results for this round
-- MAGIC
-- MAGIC The round is the number of files loaded so far.

-- COMMAND ----------

WITH actual AS (
    SELECT
      (SELECT COUNT(*) FROM file_log)                                          AS files_loaded,
      (SELECT COUNT(*) FROM silver_orders WHERE NOT is_deleted)                AS active_orders,
      (SELECT COUNT(*) FROM silver_orders WHERE is_deleted)                    AS cancelled_orders,
      (SELECT COUNT(*) FROM quarantine_orders WHERE status = 'PENDING')        AS pending,
      (SELECT COUNT(*) FROM quarantine_orders WHERE status = 'RESOLVED')       AS resolved,
      (SELECT SUM(total_revenue) FROM gold_customer_revenue)                   AS total_revenue
)
SELECT a.*,
       CASE
         WHEN files_loaded = 1 AND active_orders = 5 AND cancelled_orders = 0
              AND pending = 5 AND resolved = 0 AND total_revenue = 2150
           THEN 'PASS: round 1 is as expected'
         WHEN files_loaded = 2 AND active_orders = 5 AND cancelled_orders = 1
              AND pending = 7 AND resolved = 1 AND total_revenue = 2850
           THEN 'PASS: round 2 (or a later round with nothing new) is as expected'
         ELSE raise_error('The results differ from what this round should produce')
       END AS test_result
FROM actual a;
-- Round 1: 5 active orders (1, 2, 3, 4, 6), 5 pending (order 5 conflict, order 7 unknown customer,
--          missing order_id, missing sequence, '12x.50'), revenue 2150 = 500 + 350 + 700 + 200 + 400
-- Round 2: 5 active (1, 2, 3, 6, 7), 1 cancelled (4), 7 pending (adds order 3 conflict,
--          orders 6 and 9 unknown customers), 1 resolved (order 7), revenue 2850 = 500 + 350 + 700 + 400 + 900
