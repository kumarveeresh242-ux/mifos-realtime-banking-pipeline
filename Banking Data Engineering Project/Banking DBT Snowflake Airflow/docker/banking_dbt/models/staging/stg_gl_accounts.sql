{{ config(materialized='view', schema='ANALYTICS') }}

WITH ranked AS (
    SELECT
        v:id::int                                    AS gl_account_id,
        v:name::string                               AS gl_account_name,
        v:gl_code::string                            AS gl_code,
        v:hierarchy::string                          AS hierarchy,
        v:parent_id::int                             AS parent_id,
        v:description::string                        AS description,
        v:account_usage::int                         AS account_usage,
        v:classification_enum::int                   AS classification_enum,
        CASE v:classification_enum::int
            WHEN 1 THEN 'ASSET'
            WHEN 2 THEN 'LIABILITY'
            WHEN 3 THEN 'EQUITY'
            WHEN 4 THEN 'INCOME'
            WHEN 5 THEN 'EXPENSE'
            ELSE 'OTHER'
        END                                          AS account_category,
        (v:disabled::int = 1)                        AS is_disabled,
        (v:manual_journal_entries_allowed::int = 1)  AS manual_entries_allowed,
        v:external_id::string                        AS external_id,
        TRY_TO_TIMESTAMP_NTZ(v:lastmodified_date::string) AS last_modified_at,
        v:_cdc_op::string                            AS cdc_op,
        v:_cdc_ts_ms::bigint                         AS cdc_ts_ms,
        ROW_NUMBER() OVER (
            PARTITION BY v:id::int
            ORDER BY v:_cdc_ts_ms::bigint DESC NULLS LAST
        ) AS rn
    FROM {{ source('mifos_raw', 'acc_gl_account') }}
    WHERE v:id IS NOT NULL
)

SELECT * EXCLUDE (rn)
FROM ranked
WHERE rn = 1 AND COALESCE(cdc_op, 'r') <> 'd'
