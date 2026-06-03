<?php

namespace App\Services\Outbox;

class OutboxDispatchResult
{
    /**
     * @param array<int, array<string, mixed>> $failures
     */
    private function __construct(
        private readonly ?int $shardId,
        private readonly int $selectedCount,
        private readonly bool $offsetUpdated,
        private readonly ?int $lastProcessedId,
        private readonly array $failures = [],
    ) {
    }

    public static function noShardAvailable(): self
    {
        return new self(
            shardId: null,
            selectedCount: 0,
            offsetUpdated: false,
            lastProcessedId: null,
        );
    }

    public static function noMessages(int $shardId, int $lastProcessedId): self
    {
        return new self(
            shardId: $shardId,
            selectedCount: 0,
            offsetUpdated: false,
            lastProcessedId: $lastProcessedId,
        );
    }

    public static function confirmed(int $shardId, int $selectedCount, int $lastProcessedId): self
    {
        return new self(
            shardId: $shardId,
            selectedCount: $selectedCount,
            offsetUpdated: true,
            lastProcessedId: $lastProcessedId,
        );
    }

    /**
     * @param array<int, array<string, mixed>> $failures
     */
    public static function failure(int $shardId, int $selectedCount, int $lastProcessedId, array $failures): self
    {
        return new self(
            shardId: $shardId,
            selectedCount: $selectedCount,
            offsetUpdated: false,
            lastProcessedId: $lastProcessedId,
            failures: $failures,
        );
    }

    public function shardId(): ?int
    {
        return $this->shardId;
    }

    public function selectedCount(): int
    {
        return $this->selectedCount;
    }

    public function offsetUpdated(): bool
    {
        return $this->offsetUpdated;
    }

    public function lastProcessedId(): ?int
    {
        return $this->lastProcessedId;
    }

    public function processedMessages(): bool
    {
        return $this->selectedCount > 0 && $this->offsetUpdated;
    }

    public function failed(): bool
    {
        return $this->failures !== [];
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function failures(): array
    {
        return $this->failures;
    }
}
