<?php

namespace App\Services\Kafka;

class KafkaProduceResult
{
    /**
     * @param array<int, array<string, mixed>> $failures
     * @param array<string, array<string, mixed>> $deliveryReports
     */
    private function __construct(
        private readonly bool $confirmed,
        private readonly int $attemptedCount,
        private readonly int $confirmedCount,
        private readonly array $failures = [],
        private readonly array $deliveryReports = [],
        private readonly ?int $flushResultCode = null,
    ) {
    }

    /**
     * @param array<string, array<string, mixed>> $deliveryReports
     */
    public static function confirmed(int $attemptedCount, array $deliveryReports = [], ?int $flushResultCode = null): self
    {
        return new self(
            confirmed: true,
            attemptedCount: $attemptedCount,
            confirmedCount: $attemptedCount,
            deliveryReports: $deliveryReports,
            flushResultCode: $flushResultCode,
        );
    }

    /**
     * @param array<int, array<string, mixed>> $failures
     * @param array<string, array<string, mixed>> $deliveryReports
     */
    public static function failed(
        int $attemptedCount,
        array $failures,
        int $confirmedCount = 0,
        array $deliveryReports = [],
        ?int $flushResultCode = null,
    ): self {
        return new self(
            confirmed: false,
            attemptedCount: $attemptedCount,
            confirmedCount: $confirmedCount,
            failures: $failures,
            deliveryReports: $deliveryReports,
            flushResultCode: $flushResultCode,
        );
    }

    public function isConfirmed(): bool
    {
        return $this->confirmed;
    }

    public function attemptedCount(): int
    {
        return $this->attemptedCount;
    }

    public function confirmedCount(): int
    {
        return $this->confirmedCount;
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function failures(): array
    {
        return $this->failures;
    }

    /**
     * @return array<string, array<string, mixed>>
     */
    public function deliveryReports(): array
    {
        return $this->deliveryReports;
    }

    public function flushResultCode(): ?int
    {
        return $this->flushResultCode;
    }
}
