<?php

return [
    'brokers' => env('KAFKA_BROKERS', 'kafka:9092'),
    'client_id' => env('KAFKA_CLIENT_ID', 'laravel-kafka-codex'),
    'security_protocol' => env('KAFKA_SECURITY_PROTOCOL', 'plaintext'),
    'ui_url' => env('KAFKA_UI_URL', 'http://localhost:8080'),
];

