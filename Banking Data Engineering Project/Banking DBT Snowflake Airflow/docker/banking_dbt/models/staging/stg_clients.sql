{{ config(materialized='view', schema='ANALYTICS') }}

WITH ranked AS (
    SELECT
        v:id::int                                    AS client_id,
        v:account_no::string                         AS account_no,
        v:external_id::string                        AS external_id,
        v:office_id::int                             AS office_id,
        v:staff_id::int                              AS staff_id,
        v:display_name::string                       AS display_name,
        v:firstname::string                          AS first_name,
        v:middlename::string                         AS middle_name,
        v:lastname::string                           AS last_name,
        v:mobile_no::string                          AS mobile_no,
        v:email_id::string                           AS email_id,
        v:status_enum::int                           AS status_enum,
        CASE v:status_enum::int
            WHEN 100 THEN 'PENDING'
            WHEN 300 THEN 'ACTIVE'
            WHEN 600 THEN 'CLOSED'
            WHEN 700 THEN 'WITHDRAWN'
            WHEN 800 THEN 'REJECTED'
            ELSE 'OTHER'
        END                                          AS client_status,
        (v:is_blacklisted::int = 1)                  AS is_blacklisted,
        (v:is_verified::int = 1)                     AS is_verified,
        CASE WHEN v:date_of_birth IS NOT NULL THEN DATEADD(day, v:date_of_birth::int, '1970-01-01'::date) END AS date_of_birth,
        CASE WHEN v:submittedon_date IS NOT NULL THEN DATEADD(day, v:submittedon_date::int, '1970-01-01'::date) END AS submitted_date,
        CASE WHEN v:activation_date IS NOT NULL THEN DATEADD(day, v:activation_date::int, '1970-01-01'::date) END AS activation_date,
        CASE WHEN v:closedon_date IS NOT NULL THEN DATEADD(day, v:closedon_date::int, '1970-01-01'::date) END AS closed_date,
        TRY_TO_TIMESTAMP_NTZ(v:lastmodified_date::string) AS last_modified_at,
        COALESCE(TRY_TO_TIMESTAMP_NTZ(v:lastmodified_date::string), TO_TIMESTAMP_NTZ(v:_cdc_ts_ms::bigint / 1000)) AS load_timestamp,
        v:_cdc_op::string                            AS cdc_op,
        v:_cdc_ts_ms::bigint                         AS cdc_ts_ms,
        ROW_NUMBER() OVER (
            PARTITION BY v:id::int
            ORDER BY v:_cdc_ts_ms::bigint DESC NULLS LAST
        ) AS rn
    FROM {{ source('mifos_raw', 'm_client') }}
    WHERE v:id IS NOT NULL
)

SELECT * EXCLUDE (rn)
FROM ranked
WHERE rn = 1 AND COALESCE(cdc_op, 'r') <> 'd'
