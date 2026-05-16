<?php

namespace Database\Factories;

use Illuminate\Database\Eloquent\Factories\Factory;
use Illuminate\Support\Str;

/**
 * @extends Factory<\App\Models\OutboxMessage>
 */
class OutboxMessageFactory extends Factory
{
    public function definition(): array
    {
        $aggregateId = (string) $this->faker->numberBetween(1, 100000);

        return [
            'event_id' => (string) Str::uuid(),
            'shard_id' => $this->faker->numberBetween(0, max(0, config('outbox.shard_count', 16) - 1)),
            'topic' => 'orders.created',
            'key' => $aggregateId,
            'partitioning_key' => $aggregateId,
            'event_type' => 'orders.created',
            'aggregate_type' => 'order',
            'aggregate_id' => $aggregateId,
            'schema_version' => 1,
            'payload' => [
                'order_id' => $aggregateId,
                'status' => 'created',
            ],
            'headers' => [
                'content-type' => 'application/json',
            ],
            'txid' => null,
            'occurred_at' => now(),
        ];
    }
}
