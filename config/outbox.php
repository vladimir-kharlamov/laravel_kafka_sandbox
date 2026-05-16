<?php

return [
    'shard_count' => (int) env('OUTBOX_SHARD_COUNT', 16),
];
