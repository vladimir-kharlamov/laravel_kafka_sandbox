<?php

namespace Database\Factories;

use Illuminate\Database\Eloquent\Factories\Factory;
use Illuminate\Support\Str;

/**
 * @extends Factory<\App\Models\ProcessedEvent>
 */
class ProcessedEventFactory extends Factory
{
    public function definition(): array
    {
        return [
            'event_id' => (string) Str::uuid(),
            'topic' => 'orders.created',
            'partition' => 0,
            'kafka_offset' => $this->faker->numberBetween(0, 100000),
            'processed_at' => now(),
        ];
    }
}
