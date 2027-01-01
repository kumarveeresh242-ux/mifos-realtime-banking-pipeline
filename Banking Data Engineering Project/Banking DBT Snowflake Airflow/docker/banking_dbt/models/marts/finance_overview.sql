{{ config(materialized='table', schema='MARTS') }}

SELECT
    DATE_TRUNC('month', COALESCE(disbursed_date, submitted_date)) AS report_month,
    currency_code,
    loan_status,
    COUNT(DISTINCT loan_id)                                        AS loan_count,
    COUNT(DISTINCT client_id)                                      AS client_count,
    SUM(CASE WHEN is_npa THEN 1 ELSE 0 END)                        AS npa_loan_count,
    ROUND(SUM(principal_disbursed), 2)                             AS total_disbursed,
    ROUND(SUM(principal_repaid), 2)                                AS total_principal_repaid,
    ROUND(SUM(principal_outstanding), 2)                           AS total_principal_outstanding,
    ROUND(SUM(interest_charged), 2)                                AS total_interest_charged,
    ROUND(SUM(interest_repaid), 2)                                 AS total_interest_revenue,
    ROUND(SUM(fee_charges_repaid), 2)                              AS total_fee_revenue,
    ROUND(SUM(penalty_charges_repaid), 2)                          AS total_penalty_revenue,
    ROUND(SUM(interest_repaid + fee_charges_repaid + penalty_charges_repaid), 2) AS total_gross_revenue,
    ROUND(SUM(total_written_off), 2)                               AS total_written_off,
    ROUND(SUM(interest_repaid + fee_charges_repaid + penalty_charges_repaid - total_written_off), 2) AS net_loan_profit,
    ROUND(SUM(total_repayment), 2)                                 AS total_repayments_collected,
    ROUND(SUM(total_outstanding), 2)                               AS total_outstanding_balance,
    ROUND(
        CASE WHEN SUM(total_expected_repayment) > 0
             THEN (SUM(total_repayment) / SUM(total_expected_repayment)) * 100
             ELSE 0 END,
        2
    )                                                              AS collection_rate_pct
FROM {{ ref('dim_loans') }}
WHERE is_current = TRUE
GROUP BY 1, 2, 3
ORDER BY 1 DESC, 2, 3
