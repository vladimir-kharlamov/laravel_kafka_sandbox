<?php

namespace Tests\Unit;

use App\Services\Kafka\FakeKafkaProducer;
use App\Services\Kafka\KafkaOutboundMessage;
use PHPUnit\Framework\TestCase;

class FakeKafkaProducerTest extends TestCase
{
    public function test_it_records_produced_messages(): void
    {
        $producer = new FakeKafkaProducer();
        $message = $this->message('event-1');

        $result = $producer->produceBatch([$message]);

        $this->assertTrue($result->isConfirmed());
        $this->assertSame(1, $result->attemptedCount());
        $this->assertSame([$message], $producer->producedMessages());
    }

    public function test_it_can_simulate_success(): void
    {
        $producer = new FakeKafkaProducer();
        $producer->failWith('temporary failure');
        $producer->succeed();

        $result = $producer->produceBatch([
            $this->message('event-1'),
            $this->message('event-2'),
        ]);

        $this->assertTrue($result->isConfirmed());
        $this->assertSame(2, $result->confirmedCount());
        $this->assertCount(2, $result->deliveryReports());
        $this->assertSame([], $result->failures());
    }

    public function test_it_can_simulate_failure_observable_to_caller(): void
    {
        $producer = new FakeKafkaProducer();
        $producer->failWith('delivery was not confirmed');

        $result = $producer->produceBatch([$this->message('event-1')]);

        $this->assertFalse($result->isConfirmed());
        $this->assertSame(1, $result->attemptedCount());
        $this->assertSame(0, $result->confirmedCount());
        $this->assertSame('delivery was not confirmed', $result->failures()[0]['reason']);
    }

    public function test_outbound_message_normalizes_payload_and_headers(): void
    {
        $message = new KafkaOutboundMessage(
            topic: 'orders.created',
            key: 'order-1',
            payload: ['order_id' => 1],
            headers: ['attempt' => 1, 'nested' => ['a' => 'b'], 'ignored' => null],
            eventId: 'event-1',
            partitioningKey: 'order-1',
        );

        $this->assertSame('{"order_id":1}', $message->payloadForKafka());
        $this->assertSame([
            'attempt' => '1',
            'nested' => '{"a":"b"}',
            'event_id' => 'event-1',
            'partitioning_key' => 'order-1',
        ], $message->headersForKafka());
    }

    private function message(string $eventId): KafkaOutboundMessage
    {
        return new KafkaOutboundMessage(
            topic: 'orders.created',
            key: 'order-1',
            payload: ['order_id' => 1],
            headers: ['source' => 'test'],
            eventId: $eventId,
            partitioningKey: 'order-1',
        );
    }
}
