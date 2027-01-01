{{ config(materialized='view', schema='ANALYTICS') }}

WITH ranked AS (
    SELECT
        v:id::int                                    AS loan_id,
        v:account_no::string                         AS account_no,
        v:external_id::string                        AS external_id,
        v:client_id::int                             AS client_id,
        v:product_id::int                            AS product_id,
        v:loan_office_id::int                        AS office_id,
        v:loan_officer_id::int                       AS loan_officer_id,
        v:currency_code::string                      AS currency_code,
        v:loan_status_id::int                        AS loan_status_id,
        CASE v:loan_status_id::int
            WHEN 100 THEN 'SUBMITTED_PENDING_APPROVAL'
            WHEN 200 THEN 'APPROVED'
            WHEN 300 THEN 'ACTIVE'
            WHEN 500 THEN 'REJECTED'
            WHEN 600 THEN 'CLOSED_OBLIGATIONS_MET'
            WHEN 601 THEN 'CLOSED_WRITTEN_OFF'
            WHEN 602 THEN 'CLOSED_RESCHEDULED'
            WHEN 700 THEN 'OVERPAID'
            ELSE 'OTHER'
        END                                          AS loan_status,
        (v:is_npa::int = 1)                          AS is_npa,
        COALESCE(v:principal_amount::float, 0)              AS principal_amount,
        COALESCE(v:approved_principal::float, 0)            AS approved_principal,
        COALESCE(v:principal_disbursed_derived::float, 0)   AS principal_disbursed,
        COALESCE(v:principal_repaid_derived::float, 0)      AS principal_repaid,
        COALESCE(v:principal_outstanding_derived::float, 0) AS principal_outstanding,
        COALESCE(v:principal_writtenoff_derived::float, 0)  AS principal_written_off,
        COALESCE(v:interest_charged_derived::float, 0)      AS interest_charged,
        COALESCE(v:interest_repaid_derived::float, 0)       AS interest_repaid,
        COALESCE(v:interest_outstanding_derived::float, 0)  AS interest_outstanding,
        COALESCE(v:interest_waived_derived::float, 0)       AS interest_waived,
        COALESCE(v:interest_writtenoff_derived::float, 0)   AS interest_written_off,
        COALESCE(v:fee_charges_charged_derived::float, 0)   AS fee_charges_charged,
        COALESCE(v:fee_charges_repaid_derived::float, 0)    AS fee_charges_repaid,
        COALESCE(v:fee_charges_outstanding_derived::float, 0) AS fee_charges_outstanding,
        COALESCE(v:penalty_charges_charged_derived::float, 0) AS penalty_charges_charged,
        COALESCE(v:penalty_charges_repaid_derived::float, 0) AS penalty_charges_repaid,
        COALESCE(v:total_expected_repayment_derived::float, 0) AS total_expected_repayment,
        COALESCE(v:total_repayment_derived::float, 0)       AS total_repayment,
        COALESCE(v:total_outstanding_derived::float, 0)     AS total_outstanding,
        COALESCE(v:total_waived_derived::float, 0)          AS total_waived,
        COALESCE(v:total_writtenoff_derived::float, 0)      AS total_written_off,
        COALESCE(v:annual_nominal_interest_rate::float, 0)  AS annual_interest_rate,
        v:number_of_repayments::int                         AS number_of_repayments,
        v:term_frequency::int                               AS term_frequency,
        CASE WHEN v:submittedon_date IS NOT NULL THEN DATEADD(day, v:submittedon_date::int, '1970-01-01'::date) END AS submitted_date,
        CASE WHEN v:approvedon_date IS NOT NULL THEN DATEADD(day, v:approvedon_date::int, '1970-01-01'::date) END AS approved_date,
        CASE WHEN v:disbursedon_date IS NOT NULL THEN DATEADD(day, v:disbursedon_date::int, '1970-01-01'::date) END AS disbursed_date,
        CASE WHEN v:maturedon_date IS NOT NULL THEN DATEADD(day, v:maturedon_date::int, '1970-01-01'::date) END AS matured_date,
        CASE WHEN v:writtenoffon_date IS NOT NULL THEN DATEADD(day, v:writtenoffon_date::int, '1970-01-01'::date) END AS written_off_date,
        TRY_TO_TIMESTAMP_NTZ(v:lastmodified_date::string)   AS last_modified_at,
        COALESCE(TRY_TO_TIMESTAMP_NTZ(v:lastmodified_date::string), TO_TIMESTAMP_NTZ(v:_cdc_ts_ms::bigint / 1000)) AS load_timestamp,
        v:_cdc_op::string                                   AS cdc_op,
        v:_cdc_ts_ms::bigint                                AS cdc_ts_ms,
        ROW_NUMBER() OVER (
            PARTITION BY v:id::int
            ORDER BY v:_cdc_ts_ms::bigint DESC NULLS LAST
        ) AS rn
    FROM {{ source('mifos_raw', 'm_loan') }}
    WHERE v:id IS NOT NULL
)

SELECT * EXCLUDE (rn)
FROM ranked
WHERE rn = 1 AND COALESCE(cdc_op, 'r') <> 'd'
