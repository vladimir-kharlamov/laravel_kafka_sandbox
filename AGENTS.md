# AGENTS.md

## Project Context

This repository is a Laravel 10 reliability testbed for Kafka integration.

Stack:

- Laravel 10
- PostgreSQL
- Kafka
- Docker Compose
- PHP Kafka client, preferably ext-rdkafka / php-rdkafka for the first low-level implementation

Before implementing Kafka-related code, read:

- docs/architecture/kafka-reliability-notes.md

That document is the long-form architectural reference. This file contains mandatory implementation rules.

This file contains mandatory implementation rules for Codex.

## Docker Isolation Rule

The project must run in an isolated Docker environment.

Do not require PHP, Composer, PostgreSQL, Kafka, or Node to be installed directly on the host machine.

The Docker setup must support:

- creating the Laravel application;
- installing Composer dependencies;
- running migrations;
- running tests;
- starting the Laravel app;
- starting PostgreSQL;
- starting Kafka;
- starting Kafka UI;
- running `php artisan outbox:dispatch`;
- running `php artisan kafka:consume`;
- resetting local development state.

Use Docker Compose as the main local runtime entry point.

## Core Architecture

Use the transactional outbox pattern.

Never implement unsafe dual-write logic where application code commits business data to PostgreSQL and then separately sends a Kafka message.

Kafka events must be inserted into the outbox table inside the same PostgreSQL transaction as the business change.

## Required Flow

Use this flow:

1. Application service starts `DB::transaction()`.
2. Domain/business tables are modified.
3. An event is inserted into `outbox_messages` inside the same transaction.
4. Transaction commits.
5. A separate outbox dispatcher reads committed outbox rows.
6. Dispatcher sends events to Kafka.
7. Dispatcher advances processing offsets only after Kafka delivery is confirmed.
8. Kafka consumers process events idempotently.
Do not send Kafka messages directly from controllers or domain services unless explicitly requested for an experiment.

## Laravel Rules

Do not put Kafka logic in controllers.

Use service classes and Artisan commands.

Expected structure:

```text
app/
  Console/Commands/
    DispatchOutboxCommand.php
    ConsumeKafkaCommand.php
    OutboxStatsCommand.php

  Services/
    Orders/
      CreateOrderService.php

    Outbox/
      OutboxWriter.php
      OutboxDispatcher.php
      ShardResolver.php

    Kafka/
      KafkaProducerContract.php
      RdKafkaProducer.php
      KafkaOutboundMessage.php

  Models/
    Order.php
    OutboxMessage.php
    OutboxOffset.php
    ProcessedEvent.php
```

## Transactional Outbox Rules

All business operations that must emit Kafka events must write to `outbox_messages` inside the same `DB::transaction()` block.


Bad:
```php
$order->save();
$producer->send($event);
```

Good:
```php
DB::transaction(function () use ($orderData) {
    $order = Order::create($orderData);

    OutboxMessage::insertMessage(
        topic: 'orders.created',
        key: (string) $order->id,
        payload: [
            'order_id' => $order->id,
            'status' => $order->status,
        ],
        partitioningKey: (string) $order->id,
    );
});
```

## Outbox Storage Rules

The outbox_messages table is append-only.

Avoid per-message status updates such as:
NEW -> SENT
NEW -> PROCESSING
PROCESSING -> SENT

Reason: repeated updates create PostgreSQL MVCC bloat and increase vacuum pressure.

Prefer an offset-based dispatcher model using a separate outbox_offsets table.

Only the offset row should be updated after a successful Kafka batch send.

## Offset Processing Rules

Processing progress must be stored per shard.

Use a table similar to:
outbox_offsets
- shard_id
- last_processed_id
- last_processed_txid
- updated_at

## Dispatcher Rules

Processing progress must be stored per shard.

The dispatcher must:

Lock one shard offset row.
Read a batch of outbox messages for that shard.
Send the batch to Kafka.
Confirm Kafka delivery.
Update only the offset row.

Do not update every processed outbox row.

Use PostgreSQL row locking for shard ownership:
```sql
FOR UPDATE SKIP LOCKED
```

Do not process the same shard concurrently in multiple workers.

## Sharding Rules. Parallelism Rules

Dispatcher parallelism must be based on stable shards.
A message shard must be derived from partitioning_key.

Messages with the same partitioning_key must always map to the same shard to preserve ordering for the same logical entity.

Example:
shard_id = hash(partitioning_key) % OUTBOX_SHARD_COUNT
This preserves order for one logical entity.

Use PostgreSQL row locking to prevent multiple workers from processing the same shard at the same time.
Use:
```sql
FOR UPDATE SKIP LOCKED
```
when selecting shard offset rows.

## Kafka Producer Rules
Kafka producer must not assume async buffering is durable.

The dispatcher must only advance the outbox offset after Kafka acknowledges delivery.

For PHP Kafka clients, prefer explicit flush / poll / delivery report handling.

The implementation must clearly document whether the selected PHP Kafka library supports:

- idempotent producer;
- transactions;
- delivery reports;
- flush timeout;
- retry configuration;
- custom partitioning key;
- headers.

## Kafka Transaction Rules

If the selected PHP Kafka client supports Kafka transactions, dispatcher code may use transactional producer APIs.

If the selected PHP Kafka client does not support Kafka transactions reliably, use explicit delivery confirmation and idempotent consumer design instead.

Do not fake Kafka transaction support.

## PostgreSQL Safety Rules

Do not assume outbox ID order equals transaction commit order.
Parallel PostgreSQL transactions can allocate IDs in one order and commit in another order.

Do not assume PostgreSQL sequences are gapless. nextval() can produce gaps after rollbacks.
The implementation must remain correct with:
- rolled-back transactions;
- ID gaps;
- worker crashes;
- duplicate Kafka messages;
- out-of-order PostgreSQL commits.

Txid-safe dispatching may be implemented as a later experiment after the MVP.

## Consumer Rules

Kafka consumers must be idempotent.

Every event must contain a stable event_id.

Consumer-side deduplication should be implemented using a processed_events table or an equivalent idempotency mechanism.

Consumer flow:

Start DB transaction.
Check whether event_id already exists.
If yes, skip business processing.
If no, process event and insert event_id.
Commit DB transaction.
Commit Kafka consumer offset only after successful DB commit.

## Retry and DLQ Rules

Failed consumer processing must not block the whole topic indefinitely.

Implement:

retry topic;
dead-letter topic;
attempt count;
original topic;
original partition;
original offset;
exception class;
exception message;
failed_at timestamp.

## Laravel Implementation Rules

Minimum Artisan commands:
```bash
php artisan outbox:dispatch
php artisan kafka:consume orders.created
php artisan outbox:stats
```

## Required Tests

Include reliability tests, not only happy-path tests.

Required tests:

Business transaction rollback must not create an outbox message.
Business transaction commit must create exactly one outbox message.
Dispatcher must not update offset before Kafka delivery confirmation.
Dispatcher crash before Kafka confirmation must not advance offset.
Dispatcher crash after Kafka send but before offset update may produce duplicate Kafka messages.
Consumer must handle duplicates idempotently.
Multiple dispatchers must not process the same shard concurrently.
ID gaps must not break dispatcher correctness.
Out-of-order PostgreSQL commits must not cause permanent message loss.

## Observability Rules
Add structured logs for:

- outbox message created;
- dispatcher batch selected;
- Kafka send started;
- Kafka send confirmed;
- Kafka send failed;
- offset updated;
- consumer duplicate skipped;
- consumer processing failed;
- retry produced;
- DLQ produced.

Add outbox:stats to show:

- total outbox rows;
- max outbox ID;
- last processed ID per shard;
- lag per shard;
- oldest unprocessed message age;
- DLQ count.


## Documentation Rules

Every Kafka-related implementation must document:

- delivery guarantees;
- known failure modes;
- duplicate handling;
- ordering assumptions;
- selected PHP Kafka client limitations;
- PostgreSQL assumptions;
- how to run local tests.
