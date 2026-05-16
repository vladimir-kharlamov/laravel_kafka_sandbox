<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Carbon;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('outbox_offsets', function (Blueprint $table): void {
            $table->integer('shard_id')->primary();
            $table->unsignedBigInteger('last_processed_id')->default(0);
            $table->string('last_processed_txid')->nullable();
            $table->timestampTz('updated_at')->useCurrent();
        });

        $now = Carbon::now();
        $shardCount = max(1, (int) config('outbox.shard_count', 16));
        $rows = [];

        for ($shardId = 0; $shardId < $shardCount; $shardId++) {
            $rows[] = [
                'shard_id' => $shardId,
                'last_processed_id' => 0,
                'last_processed_txid' => null,
                'updated_at' => $now,
            ];
        }

        DB::table('outbox_offsets')->insert($rows);
    }

    public function down(): void
    {
        Schema::dropIfExists('outbox_offsets');
    }
};
