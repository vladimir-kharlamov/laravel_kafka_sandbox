<?php

namespace App\Services\Kafka;

interface KafkaProducerContract
{
    /**
     * @param array<int, KafkaOutboundMessage> $messages
     */
    public function produceBatch(array $messages): KafkaProduceResult;
}
