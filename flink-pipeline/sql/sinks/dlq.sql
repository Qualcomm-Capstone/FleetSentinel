CREATE TEMPORARY TABLE rejected_records (payload BYTES) WITH (
    'connector' = 'fleet',
    'role' = 'dlq',
    'bootstrap' = '${bootstrap}',
    'dlq-topic' = '${dlq-topic}'
);
