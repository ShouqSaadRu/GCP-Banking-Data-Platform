
-- SCD Type 2
MERGE `banking_silver.dim_customer` tgt
USING (
  WITH source_data AS (
    SELECT
      customer_id,
      first_name,
      last_name,
      date_of_birth,
      email,
      phone,
      kyc_status,
      CURRENT_TIMESTAMP() AS start_ts
    FROM `banking_bronze.bronze_customers`
  ),

  changed_customers AS (
    SELECT src.*
    FROM source_data src
    JOIN `banking_silver.dim_customer` tgt
      ON tgt.customer_id = src.customer_id
     AND tgt.is_current = TRUE
    WHERE
      tgt.first_name IS DISTINCT FROM src.first_name
      OR tgt.last_name IS DISTINCT FROM src.last_name
      OR tgt.email IS DISTINCT FROM src.email
      OR tgt.phone IS DISTINCT FROM src.phone
      OR tgt.kyc_status IS DISTINCT FROM src.kyc_status
  )

  SELECT *, 'EXPIRE' AS action
  FROM changed_customers

  UNION ALL

  SELECT *, 'INSERT' AS action
  FROM changed_customers

  UNION ALL

  SELECT src.*, 'INSERT' AS action
  FROM source_data src
  WHERE NOT EXISTS (
    SELECT 1
    FROM `banking_silver.dim_customer` tgt
    WHERE tgt.customer_id = src.customer_id
  )
) src

ON tgt.customer_id = src.customer_id
AND tgt.is_current = TRUE
AND src.action = 'EXPIRE'

WHEN MATCHED THEN
  UPDATE SET
    tgt.effective_end_ts = src.start_ts,
    tgt.is_current = FALSE

WHEN NOT MATCHED BY TARGET THEN
  INSERT (
    customer_sk,
    customer_id,
    first_name,
    last_name,
    date_of_birth,
    email,
    phone,
    kyc_status,
    effective_start_ts,
    effective_end_ts,
    is_current
  )
  VALUES (
    GENERATE_UUID(),
    src.customer_id,
    src.first_name,
    src.last_name,
    src.date_of_birth,
    src.email,
    src.phone,
    src.kyc_status,
    src.start_ts,
    TIMESTAMP('9999-12-31'),
    TRUE
  );
