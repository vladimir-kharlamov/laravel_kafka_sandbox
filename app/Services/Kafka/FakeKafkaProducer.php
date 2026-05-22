<?php

namespace App\Services\Kafka;

class FakeKafkaProducer implements KafkaProducerContract
{
    /**
     * @var array<int, KafkaOutboundMessage>
     */
    private array $producedMessages = [];

    private ?string $failureReason = null;

    public function produceBatch(array $messages): KafkaProduceResult
    {
        $this->producedMessages = [
            ...$this->producedMessages,
            ...array_values($messages),
        ];

        if ($this->failureReason !== null) {
            return KafkaProduceResult::failed(
                attemptedCount: count($messages),
                failures: [[
                    'reason' => $this->failureReason,
                ]],
            );
        }

        return KafkaProduceResult::confirmed(
            attemptedCount: count($messages),
            deliveryReports: $this->fakeDeliveryReports($messages),
        );
    }

    public function failWith(string $reason): void
    {
        $this->failureReason = $reason;
    }

    public function succeed(): void
    {
        $this->failureReason = null;
    }

    /**
     * @return array<int, KafkaOutboundMessage>
     */
    public function producedMessages(): array
    {
        return $this->producedMessages;
    }

    public function reset(): void
    {
        $this->producedMessages = [];
        $this->failureReason = null;
    }

    /**
     * @param array<int, KafkaOutboundMessage> $messages
     * @return array<string, array<string, mixed>>
     */
    private function fakeDeliveryReports(array $messages): array
    {
        $reports = [];

        foreach ($messages as $index => $message) {
            $reports[$message->eventId] = [
                'event_id' => $message->eventId,
                'topic' => $message->topic,
                'partition' => 0,
                'offset' => $index,
            ];
        }

        return $reports;
    }
}
