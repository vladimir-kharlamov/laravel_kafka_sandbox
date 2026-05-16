<?php

namespace Database\Factories;

use Illuminate\Database\Eloquent\Factories\Factory;

/**
 * @extends Factory<\App\Models\Order>
 */
class OrderFactory extends Factory
{
    public function definition(): array
    {
        return [
            'status' => 'created',
            'amount' => $this->faker->randomFloat(2, 1, 1000),
            'currency' => 'USD',
        ];
    }
}
