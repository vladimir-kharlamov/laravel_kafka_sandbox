<?php

return [
    'brokers' => env('KAFKA_BROKERS', 'kafka:9092'),
    'client_id' => env('KAFKA_CLIENT_ID', 'laravel-kafka-codex'),
    'security_protocol' => env('KAFKA_SECURITY_PROTOCOL', 'plaintext'),
    'ui_url' => env('KAFKA_UI_URL', 'http://localhost:8080'),
    'flush_timeout_ms' => (int) env('KAFKA_FLUSH_TIMEOUT_MS', 10000),
    'message_timeout_ms' => (int) env('KAFKA_MESSAGE_TIMEOUT_MS', 30000),
    'enable_idempotence' => (bool) env('KAFKA_ENABLE_IDEMPOTENCE', true),
    'acks' => env('KAFKA_ACKS', 'all'),
    'retries' => (int) env('KAFKA_RETRIES', 2147483647),
];
