{{ config(materialized='table', schema='MARTS') }}

SELECT
    client_id,
    account_no,
    external_id,
    office_id,
    staff_id,
    display_name,
    first_name,
    last_name,
    mobile_no,
    email_id,
    client_status,
    is_blacklisted,
    is_verified,
    date_of_birth,
    submitted_date,
    activation_date,
    closed_date,
    dbt_valid_from AS effective_from,
    dbt_valid_to   AS effective_to,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM {{ ref('clients_snapshot') }}
