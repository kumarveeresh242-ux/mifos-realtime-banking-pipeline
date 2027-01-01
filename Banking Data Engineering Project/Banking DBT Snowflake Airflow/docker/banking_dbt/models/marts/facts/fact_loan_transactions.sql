{{ config(materialized='incremental', unique_key='transaction_id', schema='MARTS') }}

SELECT
    t.transaction_id,
    t.loan_id,
    l.client_id,
    l.product_id,
    t.office_id,
    l.currency_code,
    t.transaction_type,
    t.is_reversed,
    t.transaction_date,
    t.submitted_date,
    t.amount,
    t.principal_portion,
    t.interest_portion,
    t.fee_portion,
    t.penalty_portion,
    t.overpayment_portion,
    t.outstanding_balance_after,
    t.created_at,
    t.last_modified_at
FROM {{ ref('stg_loan_transactions') }} t
LEFT JOIN {{ ref('stg_loans') }} l
    ON t.loan_id = l.loan_id
{% if is_incremental() %}
WHERE COALESCE(t.last_modified_at, t.created_at, '1970-01-01'::timestamp_ntz) > (
    SELECT COALESCE(MAX(COALESCE(last_modified_at, created_at, '1970-01-01'::timestamp_ntz)), '1970-01-01'::timestamp_ntz)
    FROM {{ this }}
)
{% endif %}
