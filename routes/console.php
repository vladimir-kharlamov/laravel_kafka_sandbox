<?php

use Illuminate\Support\Facades\Artisan;

Artisan::command('about:runtime', function (): void {
    $this->info('Laravel Kafka Reliability Testbed runtime is available.');
})->purpose('Show a small runtime smoke-test message');

