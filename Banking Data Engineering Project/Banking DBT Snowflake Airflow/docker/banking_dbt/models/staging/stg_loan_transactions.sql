{{ config(materialized='view', schema='ANALYTICS') }}

WITH ranked AS (
    SELECT
        v:id::bigint                                        AS transaction_id,
        v:loan_id::int                                      AS loan_id,
        v:office_id::int                                    AS office_id,
        v:transaction_type_enum::int                        AS transaction_type_enum,
        CASE v:transaction_type_enum::int
            WHEN 1 THEN 'DISBURSEMENT'
            WHEN 2 THEN 'REPAYMENT'
            WHEN 3 THEN 'CONTRA'
            WHEN 4 THEN 'WAIVE_INTEREST'
            WHEN 5 THEN 'REPAYMENT_AT_DISBURSEMENT'
            WHEN 6 THEN 'WRITE_OFF'
            WHEN 8 THEN 'RECOVERY_REPAYMENT'
            WHEN 9 THEN 'WAIVE_CHARGES'
            ELSE 'OTHER'
        END                                                 AS transaction_type,
        (v:is_reversed::int = 1)                            AS is_reversed,
        CASE WHEN v:transaction_date IS NOT NULL THEN DATEADD(day, v:transaction_date::int, '1970-01-01'::date) END AS transaction_date,
        CASE WHEN v:submitted_on_date IS NOT NULL THEN DATEADD(day, v:submitted_on_date::int, '1970-01-01'::date) END AS submitted_date,
        COALESCE(v:amount::float, 0)                        AS amount,
        COALESCE(v:principal_portion_derived::float, 0)     AS principal_portion,
        COALESCE(v:interest_portion_derived::float, 0)      AS interest_portion,
        COALESCE(v:fee_charges_portion_derived::float, 0)   AS fee_portion,
        COALESCE(v:penalty_charges_portion_derived::float, 0) AS penalty_portion,
        COALESCE(v:overpayment_portion_derived::float, 0)   AS overpayment_portion,
        COALESCE(v:outstanding_loan_balance_derived::float, 0) AS outstanding_balance_after,
        TRY_TO_TIMESTAMP_NTZ(v:created_date::string)        AS created_at,
        TRY_TO_TIMESTAMP_NTZ(v:lastmodified_date::string)   AS last_modified_at,
        v:_cdc_op::string                                   AS cdc_op,
        v:_cdc_ts_ms::bigint                                AS cdc_ts_ms,
        ROW_NUMBER() OVER (
            PARTITION BY v:id::bigint
            ORDER BY v:_cdc_ts_ms::bigint DESC NULLS LAST
        ) AS rn
    FROM {{ source('mifos_raw', 'm_loan_transaction') }}
    WHERE v:id IS NOT NULL
)

SELECT * EXCLUDE (rn)
FROM ranked
WHERE rn = 1 AND COALESCE(cdc_op, 'r') <> 'd'
