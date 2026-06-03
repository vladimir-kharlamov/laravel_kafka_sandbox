<?php

namespace App\Providers;

use App\Services\Kafka\KafkaProducerContract;
use App\Services\Kafka\RdKafkaProducer;
use Illuminate\Support\ServiceProvider;

class AppServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->app->bind(KafkaProducerContract::class, RdKafkaProducer::class);
    }

    public function boot(): void
    {
        //
    }
}
