{{ config(materialized='table', schema='MARTS') }}

SELECT
    gl_account_id,
    gl_code,
    gl_account_name,
    account_category,
    account_usage,
    parent_id,
    hierarchy,
    description,
    is_disabled,
    manual_entries_allowed,
    last_modified_at
FROM {{ ref('stg_gl_accounts') }}
