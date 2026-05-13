<?php

namespace Tests\Feature;

use Tests\TestCase;

class RuntimeSmokeTest extends TestCase
{
    public function test_homepage_returns_runtime_marker(): void
    {
        $this->get('/')
            ->assertOk()
            ->assertSee('Laravel Kafka Reliability Testbed');
    }
}

