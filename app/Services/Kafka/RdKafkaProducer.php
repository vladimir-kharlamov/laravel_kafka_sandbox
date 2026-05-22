<?php

namespace App\Services\Kafka;

use RdKafka\Conf;
use RdKafka\Message;
use RdKafka\Producer;
use RuntimeException;
use Throwable;

class RdKafkaProducer implements KafkaProducerContract
{
    private Producer $producer;

    private int $flushTimeoutMs;

    /**
     * @var array<string, array<string, mixed>>
     */
    private array $deliveryReports = [];

    /**
     * @var array<string, \RdKafka\ProducerTopic>
     */
    private array $topics = [];

    /**
     * @param array<string, mixed>|null $config
     */
    public function __construct(?array $config = null)
    {
        if (! extension_loaded('rdkafka') || ! class_exists(Producer::class)) {
            throw new RuntimeException('The rdkafka PHP extension is required for RdKafkaProducer.');
        }

        $config ??= config('kafka');
        $brokers = (string) ($config['brokers'] ?? '');

        if ($brokers === '') {
            throw new RuntimeException('Kafka broker list is empty.');
        }

        $this->flushTimeoutMs = (int) ($config['flush_timeout_ms'] ?? 10000);

        $conf = new Conf();
        $this->setConf($conf, 'bootstrap.servers', $brokers);
        $this->setConf($conf, 'client.id', (string) ($config['client_id'] ?? 'laravel-kafka-codex'));
        $this->setConf($conf, 'security.protocol', (string) ($config['security_protocol'] ?? 'plaintext'));
        $this->setConf($conf, 'enable.idempotence', ((bool) ($config['enable_idempotence'] ?? true)) ? 'true' : 'false');
        $this->setConf($conf, 'acks', (string) ($config['acks'] ?? 'all'));
        $this->setConf($conf, 'retries', (string) ($config['retries'] ?? 2147483647));
        $this->setConf($conf, 'message.timeout.ms', (string) ($config['message_timeout_ms'] ?? 30000));

        $conf->setDrMsgCb(function (Producer $producer, Message $message): void {
            $eventId = (string) $message->opaque;

            $this->deliveryReports[$eventId] = [
                'event_id' => $eventId,
                'topic' => $message->topic_name,
                'partition' => $message->partition,
                'offset' => $message->offset,
                'error_code' => $message->err,
                'error' => $message->err === RD_KAFKA_RESP_ERR_NO_ERROR ? null : $message->errstr(),
            ];
        });

        $this->producer = new Producer($conf);
    }

    public function produceBatch(array $messages): KafkaProduceResult
    {
        $this->deliveryReports = [];
        $failures = $this->validateMessages($messages);

        if ($failures !== []) {
            return KafkaProduceResult::failed(
                attemptedCount: count($messages),
                failures: $failures,
            );
        }

        try {
            foreach ($messages as $message) {
                $this->topic($message->topic)->producev(
                    RD_KAFKA_PARTITION_UA,
                    0,
                    $message->payloadForKafka(),
                    $message->key,
                    $message->headersForKafka(),
                    null,
                    $message->eventId,
                );
            }
        } catch (Throwable $exception) {
            return KafkaProduceResult::failed(
                attemptedCount: count($messages),
                failures: [[
                    'reason' => $exception->getMessage(),
                    'exception' => $exception::class,
                ]],
                deliveryReports: $this->deliveryReports,
            );
        }

        $flushResult = $this->producer->flush($this->flushTimeoutMs);

        return $this->resultFromDeliveryReports($messages, $flushResult);
    }

    private function topic(string $name): \RdKafka\ProducerTopic
    {
        return $this->topics[$name] ??= $this->producer->newTopic($name);
    }

    /**
     * @param array<int, mixed> $messages
     * @return array<int, array<string, mixed>>
     */
    private function validateMessages(array $messages): array
    {
        $failures = [];
        $seenEventIds = [];

        foreach ($messages as $index => $message) {
            if (! $message instanceof KafkaOutboundMessage) {
                $failures[] = [
                    'index' => $index,
                    'reason' => 'Batch contains a non-KafkaOutboundMessage value.',
                ];

                continue;
            }

            if (isset($seenEventIds[$message->eventId])) {
                $failures[] = [
                    'event_id' => $message->eventId,
                    'reason' => 'Batch contains duplicate event_id values.',
                ];
            }

            $seenEventIds[$message->eventId] = true;
        }

        return $failures;
    }

    /**
     * @param array<int, KafkaOutboundMessage> $messages
     */
    private function resultFromDeliveryReports(array $messages, int $flushResult): KafkaProduceResult
    {
        $failures = [];

        if ($flushResult !== RD_KAFKA_RESP_ERR_NO_ERROR) {
            $failures[] = [
                'reason' => 'Kafka producer flush did not confirm all messages.',
                'error_code' => $flushResult,
            ];
        }

        foreach ($messages as $message) {
            $report = $this->deliveryReports[$message->eventId] ?? null;

            if ($report === null) {
                $failures[] = [
                    'event_id' => $message->eventId,
                    'reason' => 'Kafka delivery report was not received.',
                ];

                continue;
            }

            if (($report['error_code'] ?? null) !== RD_KAFKA_RESP_ERR_NO_ERROR) {
                $failures[] = [
                    'event_id' => $message->eventId,
                    'reason' => $report['error'] ?? 'Kafka delivery failed.',
                    'error_code' => $report['error_code'] ?? null,
                ];
            }
        }

        if ($failures !== []) {
            return KafkaProduceResult::failed(
                attemptedCount: count($messages),
                failures: $failures,
                confirmedCount: $this->confirmedDeliveryCount(),
                deliveryReports: $this->deliveryReports,
                flushResultCode: $flushResult,
            );
        }

        return KafkaProduceResult::confirmed(
            attemptedCount: count($messages),
            deliveryReports: $this->deliveryReports,
            flushResultCode: $flushResult,
        );
    }

    private function confirmedDeliveryCount(): int
    {
        return count(array_filter(
            $this->deliveryReports,
            fn (array $report): bool => ($report['error_code'] ?? null) === RD_KAFKA_RESP_ERR_NO_ERROR,
        ));
    }

    private function setConf(Conf $conf, string $name, string $value): void
    {
        $conf->set($name, $value);
    }
}
