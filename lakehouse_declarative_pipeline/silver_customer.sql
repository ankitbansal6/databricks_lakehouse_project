
-- Step 1: Standardize offline customers -------------------------------------
 
CREATE OR REFRESH STREAMING TABLE stg_offline_customers AS
SELECT
  CASE
    WHEN length(regexp_replace(phone_number, '[^0-9]', '')) >= 10
      THEN substring(regexp_replace(phone_number, '[^0-9]', ''), -10, 10)
    ELSE regexp_replace(phone_number, '[^0-9]', '')
  END AS customer_key,
  CAST(customer_id AS INT)    AS offline_customer_id,
  CAST(NULL AS STRING)        AS online_customer_id,
  trim(customer_name)         AS customer_name,
  lower(trim(email))          AS email,
  trim(city)                  AS city,
  CAST(last_update AS TIMESTAMP) AS _source_ts,
  1                            AS source_priority
FROM STREAM(retail_lakehouse.bronze.offline_customers);
 
-- Step 2: Standardize online customers (embedded per order) -----------------
 
CREATE OR REFRESH STREAMING TABLE stg_online_customers AS
SELECT
  CASE
    WHEN length(regexp_replace(customer.phone, '[^0-9]', '')) >= 10
      THEN substring(regexp_replace(customer.phone, '[^0-9]', ''), -10, 10)
    ELSE regexp_replace(customer.phone, '[^0-9]', '')
  END AS customer_key,
  CAST(NULL AS INT)           AS offline_customer_id,
  customer.customer_id        AS online_customer_id,
  trim(customer.name)         AS customer_name,
  lower(trim(customer.email)) AS email,
  CAST(NULL AS STRING)        AS city,               -- online source never has city
  CAST(order_timestamp AS TIMESTAMP) AS _source_ts,
  2                            AS source_priority
FROM STREAM(retail_lakehouse.bronze.online_orders_raw);
 
-- Step 3: Union + composite sequence key -------------------------------------
-- _seq_key sorts by priority first (zero-padded), then timestamp, as a single
-- string. Online (priority 2) always outranks offline (priority 1) on ties.
 
CREATE OR REFRESH STREAMING TABLE stg_customer_updates AS
SELECT
  *,
  concat(lpad(source_priority, 2, '0'), date_format(_source_ts, 'yyyyMMddHHmmssSSS')) AS _seq_key
FROM (
  SELECT * FROM STREAM(stg_offline_customers)
  UNION ALL
  SELECT * FROM STREAM(stg_online_customers)
);
 
-- Step 4: Split valid vs invalid (quarantine) --------------------------------
 
CREATE OR REFRESH STREAMING TABLE stg_customer_valid AS
SELECT *
FROM STREAM(stg_customer_updates)
WHERE length(customer_key) = 10;
 
CREATE OR REFRESH STREAMING TABLE customer_quarantine AS
SELECT
  *,
  'invalid_phone_number' AS _reject_reason,
  current_timestamp()    AS _quarantined_at
FROM STREAM(stg_customer_updates)
WHERE length(customer_key) != 10;
 
-- Step 5: AUTO CDC INTO the final SCD1 customer dimension --------------------
-- IGNORE NULL UPDATES: an incoming row's NULLs never overwrite an existing
-- target value. This is what lets, e.g., an online-only update leave the
-- offline-sourced `city` untouched, and an offline-only update leave a
-- previously-captured online `email` untouched — the attribute-prioritization
-- rule from the spec, with no manual COALESCE logic required.
 
CREATE OR REFRESH STREAMING TABLE customer_dim;
 
CREATE FLOW customer_dim_flow AS AUTO CDC INTO customer_dim
FROM STREAM(stg_customer_valid)
KEYS (customer_key)
IGNORE NULL UPDATES
SEQUENCE BY _seq_key
COLUMNS * EXCEPT (source_priority, _seq_key, _source_ts)
STORED AS SCD TYPE 1;
