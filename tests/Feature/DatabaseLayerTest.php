<?php

namespace Tests\Feature;

use App\Models\OutboxMessage;
use App\Models\OutboxOffset;
use App\Models\ProcessedEvent;
use Illuminate\Database\QueryException;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\Str;
use Tests\TestCase;

class DatabaseLayerTest extends TestCase
{
    use RefreshDatabase;

    public function test_required_tables_exist(): void
    {
        $this->assertTrue(Schema::hasTable('orders'));
        $this->assertTrue(Schema::hasTable('outbox_messages'));
        $this->assertTrue(Schema::hasTable('outbox_offsets'));
        $this->assertTrue(Schema::hasTable('processed_events'));
    }

    public function test_outbox_offsets_are_initialized_for_configured_shards(): void
    {
        $this->assertSame(16, OutboxOffset::query()->count());
        $this->assertSame(range(0, 15), OutboxOffset::query()->orderBy('shard_id')->pluck('shard_id')->all());

        OutboxOffset::query()->each(function (OutboxOffset $offset): void {
            $this->assertSame(0, $offset->last_processed_id);
            $this->assertNull($offset->last_processed_txid);
        });
    }

    public function test_processed_events_enforces_event_id_uniqueness(): void
    {
        $eventId = (string) Str::uuid();

        ProcessedEvent::query()->create([
            'event_id' => $eventId,
            'topic' => 'orders.created',
            'partition' => 0,
            'kafka_offset' => 10,
        ]);

        $this->expectException(QueryException::class);

        ProcessedEvent::query()->create([
            'event_id' => $eventId,
            'topic' => 'orders.created',
            'partition' => 0,
            'kafka_offset' => 11,
        ]);
    }

    public function test_outbox_messages_store_jsonb_payload_and_headers(): void
    {
        $message = OutboxMessage::factory()->create([
            'payload' => [
                'order_id' => 'order-123',
                'status' => 'created',
                'lines' => [
                    ['sku' => 'sku-1', 'quantity' => 2],
                ],
            ],
            'headers' => [
                'trace_id' => 'trace-123',
                'source' => 'database-layer-test',
            ],
        ]);

        $message->refresh();

        $this->assertSame('order-123', $message->payload['order_id']);
        $this->assertSame('sku-1', $message->payload['lines'][0]['sku']);
        $this->assertSame('trace-123', $message->headers['trace_id']);
        $this->assertSame('database-layer-test', $message->headers['source']);
    }
}
