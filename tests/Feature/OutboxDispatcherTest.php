<?php

namespace Tests\Feature;

use App\Models\OutboxMessage;
use App\Models\OutboxOffset;
use App\Services\Kafka\FakeKafkaProducer;
use App\Services\Outbox\OutboxDispatcher;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\DB;
use PDO;
use Tests\TestCase;

class OutboxDispatcherTest extends TestCase
{
    use RefreshDatabase;

    public function test_dispatcher_sends_available_outbox_messages(): void
    {
        $producer = new FakeKafkaProducer();
        $dispatcher = new OutboxDispatcher($producer);
        $message = OutboxMessage::factory()->create([
            'shard_id' => 0,
            'event_id' => '00000000-0000-0000-0000-000000000001',
            'topic' => 'orders.created',
            'key' => 'order-1',
            'partitioning_key' => 'order-1',
            'payload' => ['order_id' => 1],
            'headers' => ['trace_id' => 'trace-1'],
        ]);

        $result = $dispatcher->dispatchOnce();

        $this->assertTrue($result->processedMessages());
        $this->assertSame(0, $result->shardId());
        $this->assertSame(1, $result->selectedCount());
        $this->assertCount(1, $producer->producedMessages());
        $this->assertSame($message->event_id, $producer->producedMessages()[0]->eventId);
        $this->assertSame('orders.created', $producer->producedMessages()[0]->topic);
        $this->assertSame('order-1', $producer->producedMessages()[0]->key);
        $this->assertSame(['order_id' => 1], $producer->producedMessages()[0]->payload);
        $this->assertSame(['trace_id' => 'trace-1'], $producer->producedMessages()[0]->headers);
    }

    public function test_dispatcher_updates_offset_after_successful_kafka_confirmation(): void
    {
        $producer = new FakeKafkaProducer();
        $dispatcher = new OutboxDispatcher($producer);
        OutboxMessage::factory()->create(['shard_id' => 0]);
        $lastMessage = OutboxMessage::factory()->create(['shard_id' => 0]);

        $result = $dispatcher->dispatchOnce(batchSize: 100);

        $this->assertTrue($result->processedMessages());
        $this->assertSame($lastMessage->id, $result->lastProcessedId());
        $this->assertSame($lastMessage->id, OutboxOffset::query()->find(0)->last_processed_id);
    }

    public function test_dispatcher_does_not_update_offset_when_producer_fails(): void
    {
        $producer = new FakeKafkaProducer();
        $producer->failWith('delivery was not confirmed');
        $dispatcher = new OutboxDispatcher($producer);
        OutboxMessage::factory()->create(['shard_id' => 0]);

        $result = $dispatcher->dispatchOnce();

        $this->assertTrue($result->failed());
        $this->assertFalse($result->offsetUpdated());
        $this->assertSame(0, OutboxOffset::query()->find(0)->last_processed_id);
    }

    public function test_dispatcher_does_not_process_messages_below_or_equal_last_processed_id(): void
    {
        $producer = new FakeKafkaProducer();
        $dispatcher = new OutboxDispatcher($producer);
        $alreadyProcessed = OutboxMessage::factory()->create([
            'shard_id' => 0,
            'event_id' => '00000000-0000-0000-0000-000000000001',
        ]);
        $pending = OutboxMessage::factory()->create([
            'shard_id' => 0,
            'event_id' => '00000000-0000-0000-0000-000000000002',
        ]);

        OutboxOffset::query()->whereKey(0)->update([
            'last_processed_id' => $alreadyProcessed->id,
        ]);

        $result = $dispatcher->dispatchOnce();

        $this->assertTrue($result->processedMessages());
        $this->assertSame($pending->id, $result->lastProcessedId());
        $this->assertCount(1, $producer->producedMessages());
        $this->assertSame($pending->event_id, $producer->producedMessages()[0]->eventId);
    }

    public function test_outbox_messages_remain_append_only_and_unchanged_after_dispatch(): void
    {
        $producer = new FakeKafkaProducer();
        $dispatcher = new OutboxDispatcher($producer);
        $messages = OutboxMessage::factory()->count(2)->create(['shard_id' => 0]);
        $ids = $messages->pluck('id')->all();
        $before = $this->rawOutboxRows($ids);

        $result = $dispatcher->dispatchOnce();

        $this->assertTrue($result->processedMessages());
        $this->assertSame($before, $this->rawOutboxRows($ids));
    }

    public function test_locked_shard_is_skipped_so_another_dispatcher_cannot_process_same_shard(): void
    {
        $producer = new FakeKafkaProducer();
        $dispatcher = new OutboxDispatcher($producer);
        OutboxMessage::factory()->create([
            'shard_id' => 0,
            'event_id' => '00000000-0000-0000-0000-000000000001',
        ]);
        $unlockedMessage = OutboxMessage::factory()->create([
            'shard_id' => 1,
            'event_id' => '00000000-0000-0000-0000-000000000002',
        ]);
        $lockConnection = $this->newPdoConnection();

        try {
            $lockConnection->beginTransaction();
            $lockConnection->query('SELECT * FROM outbox_offsets WHERE shard_id = 0 FOR UPDATE')->fetch();

            $result = $dispatcher->dispatchOnce();

            $this->assertTrue($result->processedMessages());
            $this->assertSame(1, $result->shardId());
            $this->assertCount(1, $producer->producedMessages());
            $this->assertSame($unlockedMessage->event_id, $producer->producedMessages()[0]->eventId);
            $this->assertSame(0, OutboxOffset::query()->find(0)->last_processed_id);
            $this->assertSame($unlockedMessage->id, OutboxOffset::query()->find(1)->last_processed_id);
        } finally {
            if ($lockConnection->inTransaction()) {
                $lockConnection->rollBack();
            }
        }
    }

    /**
     * @param array<int, int> $ids
     * @return array<int, array<string, mixed>>
     */
    private function rawOutboxRows(array $ids): array
    {
        return DB::table('outbox_messages')
            ->whereIn('id', $ids)
            ->orderBy('id')
            ->get()
            ->map(fn (object $row): array => (array) $row)
            ->all();
    }

    private function newPdoConnection(): PDO
    {
        $config = config('database.connections.pgsql');
        $pdo = new PDO(
            sprintf(
                'pgsql:host=%s;port=%s;dbname=%s',
                $config['host'],
                $config['port'],
                $config['database'],
            ),
            $config['username'],
            $config['password'],
        );
        $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

        return $pdo;
    }
}
