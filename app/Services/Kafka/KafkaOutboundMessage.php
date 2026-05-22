<?php

namespace App\Services\Kafka;

use JsonException;

class KafkaOutboundMessage
{
    /**
     * @param array<string, mixed>|string $payload
     * @param array<string, mixed> $headers
     */
    public function __construct(
        public readonly string $topic,
        public readonly ?string $key,
        public readonly array|string $payload,
        public readonly array $headers,
        public readonly string $eventId,
        public readonly string $partitioningKey,
    ) {
    }

    /**
     * @throws JsonException
     */
    public function payloadForKafka(): string
    {
        if (is_string($this->payload)) {
            return $this->payload;
        }

        return json_encode($this->payload, JSON_THROW_ON_ERROR);
    }

    /**
     * @return array<string, string>
     */
    public function headersForKafka(): array
    {
        return [
            ...$this->normalizeHeaders($this->headers),
            'event_id' => $this->eventId,
            'partitioning_key' => $this->partitioningKey,
        ];
    }

    /**
     * @param array<string, mixed> $headers
     * @return array<string, string>
     */
    private function normalizeHeaders(array $headers): array
    {
        $normalized = [];

        foreach ($headers as $name => $value) {
            if ($value === null) {
                continue;
            }

            $normalized[(string) $name] = is_scalar($value)
                ? (string) $value
                : json_encode($value, JSON_THROW_ON_ERROR);
        }

        return $normalized;
    }
}
