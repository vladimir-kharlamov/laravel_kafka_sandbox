<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('outbox_messages', function (Blueprint $table): void {
            $table->bigIncrements('id');
            $table->uuid('event_id')->unique();
            $table->integer('shard_id')->index();
            $table->string('topic')->index();
            $table->string('key')->nullable();
            $table->string('partitioning_key');
            $table->string('event_type');
            $table->string('aggregate_type');
            $table->string('aggregate_id');
            $table->integer('schema_version')->default(1);
            $table->jsonb('payload');
            $table->jsonb('headers')->nullable();
            $table->string('txid')->nullable();
            $table->timestampTz('occurred_at');
            $table->timestampTz('created_at')->useCurrent()->index();

            $table->index(['shard_id', 'id']);
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('outbox_messages');
    }
};
