<?php

namespace App\Console\Commands;

use App\Services\Outbox\OutboxDispatcher;
use Illuminate\Console\Command;

class DispatchOutboxCommand extends Command
{
    protected $signature = 'outbox:dispatch
        {--once : Process at most one shard batch and exit}
        {--sleep=1 : Seconds to sleep between polling attempts}
        {--batch=100 : Maximum messages to send from one shard in one batch}
        {--shard-count= : Optional upper bound for shard IDs to scan}';

    protected $description = 'Dispatch committed outbox messages to Kafka using simple per-shard offsets.';

    public function handle(OutboxDispatcher $dispatcher): int
    {
        $batchSize = max(1, (int) $this->option('batch'));
        $sleepSeconds = max(0, (int) $this->option('sleep'));
        $shardCount = $this->option('shard-count') === null
            ? null
            : max(1, (int) $this->option('shard-count'));

        do {
            $result = $dispatcher->dispatchOnce(
                batchSize: $batchSize,
                shardCount: $shardCount,
            );

            if ($result->failed()) {
                $this->error('Outbox dispatch failed; offset was not advanced.');

                return self::FAILURE;
            }

            if ($result->processedMessages()) {
                $this->info(sprintf(
                    'Dispatched %d outbox message(s) from shard %d; offset advanced to %d.',
                    $result->selectedCount(),
                    $result->shardId(),
                    $result->lastProcessedId(),
                ));
            } elseif ($this->option('once')) {
                $this->info('No outbox messages available.');
            }

            if (! $this->option('once') && ! $result->processedMessages() && $sleepSeconds > 0) {
                sleep($sleepSeconds);
            }
        } while (! $this->option('once'));

        return self::SUCCESS;
    }
}
