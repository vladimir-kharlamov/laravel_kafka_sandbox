<?php

namespace App\Services\Outbox;

use App\Services\Kafka\KafkaOutboundMessage;
use App\Services\Kafka\KafkaProducerContract;
use Illuminate\Support\Collection;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;

class OutboxDispatcher
{
    public function __construct(
        private readonly KafkaProducerContract $producer,
    ) {
    }

    public function dispatchOnce(int $batchSize = 100, ?int $shardCount = null): OutboxDispatchResult
    {
        $batchSize = max(1, $batchSize);

        return DB::transaction(function () use ($batchSize, $shardCount): OutboxDispatchResult {
            $offset = $this->lockNextShardWithPendingMessages($shardCount);

            if ($offset === null) {
                Log::info('outbox.dispatcher.no_shard_available');

                return OutboxDispatchResult::noShardAvailable();
            }

            $messages = $this->readBatch(
                shardId: (int) $offset->shard_id,
                lastProcessedId: (int) $offset->last_processed_id,
                batchSize: $batchSize,
            );

            Log::info('outbox.dispatcher.batch_selected', [
                'shard_id' => (int) $offset->shard_id,
                'last_processed_id' => (int) $offset->last_processed_id,
                'selected_count' => $messages->count(),
                'batch_size' => $batchSize,
            ]);

            if ($messages->isEmpty()) {
                return OutboxDispatchResult::noMessages(
                    shardId: (int) $offset->shard_id,
                    lastProcessedId: (int) $offset->last_processed_id,
                );
            }

            $outboundMessages = $this->toKafkaMessages($messages);

            Log::info('outbox.dispatcher.kafka_send_started', [
                'shard_id' => (int) $offset->shard_id,
                'message_count' => count($outboundMessages),
                'first_outbox_id' => (int) $messages->first()->id,
                'last_outbox_id' => (int) $messages->last()->id,
            ]);

            $produceResult = $this->producer->produceBatch($outboundMessages);

            if (! $produceResult->isConfirmed()) {
                Log::warning('outbox.dispatcher.kafka_send_failed', [
                    'shard_id' => (int) $offset->shard_id,
                    'message_count' => count($outboundMessages),
                    'failures' => $produceResult->failures(),
                ]);

                return OutboxDispatchResult::failure(
                    shardId: (int) $offset->shard_id,
                    selectedCount: $messages->count(),
                    lastProcessedId: (int) $offset->last_processed_id,
                    failures: $produceResult->failures(),
                );
            }

            $maxSentId = (int) $messages->max('id');

            DB::table('outbox_offsets')
                ->where('shard_id', (int) $offset->shard_id)
                ->update([
                    'last_processed_id' => $maxSentId,
                    'updated_at' => now(),
                ]);

            Log::info('outbox.dispatcher.kafka_send_confirmed', [
                'shard_id' => (int) $offset->shard_id,
                'message_count' => count($outboundMessages),
                'last_processed_id' => $maxSentId,
            ]);

            Log::info('outbox.dispatcher.offset_updated', [
                'shard_id' => (int) $offset->shard_id,
                'last_processed_id' => $maxSentId,
            ]);

            return OutboxDispatchResult::confirmed(
                shardId: (int) $offset->shard_id,
                selectedCount: $messages->count(),
                lastProcessedId: $maxSentId,
            );
        });
    }

    private function lockNextShardWithPendingMessages(?int $shardCount): ?object
    {
        return DB::table('outbox_offsets')
            ->when($shardCount !== null, fn ($query) => $query->where('shard_id', '<', max(1, $shardCount)))
            ->whereExists(function ($query): void {
                $query->selectRaw('1')
                    ->from('outbox_messages')
                    ->whereColumn('outbox_messages.shard_id', 'outbox_offsets.shard_id')
                    ->whereColumn('outbox_messages.id', '>', 'outbox_offsets.last_processed_id');
            })
            ->orderBy('shard_id')
            ->lock('FOR UPDATE SKIP LOCKED')
            ->first();
    }

    /**
     * @return Collection<int, object>
     */
    private function readBatch(int $shardId, int $lastProcessedId, int $batchSize): Collection
    {
        return DB::table('outbox_messages')
            ->where('shard_id', $shardId)
            ->where('id', '>', $lastProcessedId)
            ->orderBy('id')
            ->limit($batchSize)
            ->get();
    }

    /**
     * @param Collection<int, object> $messages
     * @return array<int, KafkaOutboundMessage>
     */
    private function toKafkaMessages(Collection $messages): array
    {
        return $messages
            ->map(fn (object $message): KafkaOutboundMessage => new KafkaOutboundMessage(
                topic: (string) $message->topic,
                key: $message->key === null ? null : (string) $message->key,
                payload: $this->decodeJson((string) $message->payload),
                headers: $message->headers === null ? [] : $this->decodeJson((string) $message->headers),
                eventId: (string) $message->event_id,
                partitioningKey: (string) $message->partitioning_key,
            ))
            ->all();
    }

    /**
     * @return array<string, mixed>
     */
    private function decodeJson(string $json): array
    {
        $decoded = json_decode($json, true, 512, JSON_THROW_ON_ERROR);

        return is_array($decoded) ? $decoded : [];
    }
}
