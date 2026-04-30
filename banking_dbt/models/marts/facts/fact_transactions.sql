{{ 
    config(
        materialized='incremental',
        unique_key='transaction_id',
        on_schema_change='sync_all_columns'
    ) 
}}

WITH transactions_source AS (

    SELECT
        transaction_id,
        account_id,
        amount,
        transaction_type,
        related_account_id,
        status,
        transaction_time,
        load_timestamp
    FROM {{ ref('stg_transactions') }}

),

transactions_deduplicated AS (

    SELECT
        transaction_id,
        account_id,
        amount,
        transaction_type,
        related_account_id,
        status,
        transaction_time,
        load_timestamp
    FROM transactions_source
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id
        ORDER BY load_timestamp DESC, transaction_time DESC
    ) = 1

),

accounts_deduplicated AS (

    SELECT
        account_id,
        customer_id
    FROM {{ ref('stg_accounts') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY account_id
        ORDER BY account_id
    ) = 1

),

final AS (

    SELECT
        t.transaction_id,
        t.account_id,
        a.customer_id,
        t.amount,
        t.related_account_id,
        t.status,
        t.transaction_type,
        t.transaction_time,
        t.load_timestamp
    FROM transactions_deduplicated t
    LEFT JOIN accounts_deduplicated a
        ON t.account_id = a.account_id

)

SELECT *
FROM final