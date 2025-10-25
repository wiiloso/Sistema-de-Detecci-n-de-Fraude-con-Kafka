
CREATE STREAM financial_transactions_stream (
    transaction_id VARCHAR KEY,
    account_id VARCHAR,
    amount DECIMAL(12, 2),
    timestamp VARCHAR,
    merchant VARCHAR,
    category VARCHAR,
    location VARCHAR,
    status VARCHAR
) WITH (
    KAFKA_TOPIC='trx-fraud-transactions',
    VALUE_FORMAT='JSON',
    TIMESTAMP='timestamp',
    TIMESTAMP_FORMAT='yyyy-MM-dd''T''HH:mm:ss'
);

CREATE STREAM transactions_enriched AS
SELECT
    transaction_id,
    account_id,
    amount,
    PARSE_TIMESTAMP(timestamp, 'yyyy-MM-dd''T''HH:mm:ss') AS txn_timestamp,
    merchant,
    category,
    location,
    status
FROM financial_transactions_stream
EMIT CHANGES;
