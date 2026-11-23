-- SCD Type 2

MERGE `banking_silver.dim_account` tgt
USING (
  WITH source_data AS (
    SELECT
      account_id,
      customer_id,
      account_type,
      currency,
      status,
      opened_date,
      CURRENT_TIMESTAMP() AS start_ts
    FROM `banking_bronze.bronze_accounts`
  ),

  changed_accounts AS (
    SELECT src.*
    FROM source_data src
    JOIN `banking_silver.dim_account` tgt
      ON tgt.account_id = src.account_id
     AND tgt.is_current = TRUE
    WHERE
      tgt.account_type IS DISTINCT FROM src.account_type
      OR tgt.status IS DISTINCT FROM src.status
      OR tgt.customer_id IS DISTINCT FROM src.customer_id
  )

  SELECT *, 'EXPIRE' AS action
  FROM changed_accounts

  UNION ALL

  SELECT *, 'INSERT' AS action
  FROM changed_accounts

  UNION ALL

  SELECT src.*, 'INSERT' AS action
  FROM source_data src
  WHERE NOT EXISTS (
    SELECT 1
    FROM `banking_silver.dim_account` tgt
    WHERE tgt.account_id = src.account_id
  )
) src

ON tgt.account_id = src.account_id
AND tgt.is_current = TRUE
AND src.action = 'EXPIRE'

WHEN MATCHED THEN
  UPDATE SET
    tgt.effective_end_ts = src.start_ts,
    tgt.is_current = FALSE

WHEN NOT MATCHED BY TARGET THEN
  INSERT (
    account_sk,
    account_id,
    customer_id,
    account_type,
    currency,
    status,
    opened_date,
    effective_start_ts,
    effective_end_ts,
    is_current
  )
  VALUES (
    GENERATE_UUID(),
    src.account_id,
    src.customer_id,
    src.account_type,
    src.currency,
    src.status,
    src.opened_date,
    src.start_ts,
    TIMESTAMP('9999-12-31'),
    TRUE
  );