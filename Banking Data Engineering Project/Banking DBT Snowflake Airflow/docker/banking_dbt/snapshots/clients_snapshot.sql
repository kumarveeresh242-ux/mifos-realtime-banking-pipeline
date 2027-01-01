{% snapshot clients_snapshot %}

{{
    config(
      target_database='MIFOS',
      target_schema='ANALYTICS',
      unique_key='client_id',
      strategy='timestamp',
      updated_at='load_timestamp'
    )
}}

SELECT * FROM {{ ref('stg_clients') }}

{% endsnapshot %}
