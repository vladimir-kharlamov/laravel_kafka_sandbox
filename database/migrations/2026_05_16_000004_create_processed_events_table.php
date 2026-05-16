<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('processed_events', function (Blueprint $table): void {
            $table->uuid('event_id')->primary();
            $table->string('topic');
            $table->integer('partition')->nullable();
            $table->unsignedBigInteger('kafka_offset')->nullable();
            $table->timestampTz('processed_at')->useCurrent();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('processed_events');
    }
};
