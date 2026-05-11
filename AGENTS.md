# Kafka + Laravel Reliability Rules
## Project Context
This project is a Laravel 10 testbed for reliable high-load Kafka integration.
The primary architecture is based on the transactional outbox pattern with PostgreSQL and Kafka.
The system must avoid unsafe dual-write logic where application code first commits business data to PostgreSQL and then separately sends a Kafka message. Kafka events must be persisted in the same database transaction as the business state change.
## Core Architecture
Use this flow:
1. Application service starts a PostgreSQL transaction.
2. Domain/business tables are modified.
3. An event is inserted into the `outbox` table inside the same transaction.
4. Transaction commits.
5. A separate outbox dispatcher reads committed outbox rows.
6. Dispatcher sends events to Kafka.
7. Dispatcher advances processing offsets only after Kafka delivery is confirmed.
Do not send Kafka messages directly from domain services unless explicitly requested for an experiment.
## Transactional Outbox Rules
All business operations that must emit Kafka events must write to the outbox table inside the same `DB::transaction()` block.
Bad:
```php
$order->save();
$producer->send($event);
Good:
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
Outbox Table Rules
The outbox table is append-only.
Avoid per-message status updates such as:
NEW -> SENT
NEW -> PROCESSING
PROCESSING -> SENT
These updates create PostgreSQL MVCC bloat and increase vacuum pressure.
Prefer an offset-based dispatcher model using a separate outbox_offsets table.
Offset Processing Rules
Processing progress must be stored per shard.
Use a table similar to:
outbox_offsets
- shard_id
- last_processed_id
- last_processed_txid
- updated_at
The dispatcher must:
Lock one shard offset row.
Read a batch of outbox messages for that shard.
Send the batch to Kafka.
Confirm Kafka delivery.
Update only the offset row.
Do not update every processed outbox row.
Parallelism Rules
Dispatcher parallelism must be based on stable shards.
A message shard must be derived from partitioning_key.
Messages with the same partitioning_key must always map to the same shard to preserve ordering for the same logical entity.
Example:
shard_id = hash(partitioning_key) % OUTBOX_SHARD_COUNT
Use PostgreSQL row locking to prevent multiple workers from processing the same shard at the same time.
Use:
FOR UPDATE SKIP LOCKED
when selecting shard offset rows.
Kafka Producer Rules
Kafka producer must not assume async buffering is durable.
The dispatcher must only advance the outbox offset after Kafka acknowledges delivery.
For PHP Kafka clients, prefer explicit flush / poll / delivery report handling.
The implementation must clearly document whether the selected PHP Kafka library supports:
idempotent producer;
transactions;
delivery reports;
flush timeout;
retry configuration;
custom partitioning key;
headers.
Kafka Transaction Rules
If the selected PHP Kafka client supports Kafka transactions, dispatcher code may use transactional producer APIs.
If the selected PHP Kafka client does not support Kafka transactions reliably, use explicit delivery confirmation and idempotent consumer design instead.
Do not fake Kafka transaction support.
PostgreSQL txid Safety Rules
The dispatcher must not blindly assume that id order is the same as transaction commit order.
Parallel PostgreSQL transactions can allocate IDs in one order and commit in another order.
Before implementing txid-based filtering, verify the exact PostgreSQL functions used to detect safe transaction visibility.
The project must include tests for:
transaction A inserts low ID but commits late;
transaction B inserts high ID but commits early;
dispatcher must not permanently skip transaction A's event.
ID Generation Rules
Do not assume that PostgreSQL sequences are gapless.
nextval() can produce gaps after rollbacks.
The architecture must remain correct even when outbox IDs have gaps.
If gapless IDs are required for a specific experiment, implement that as a separate documented experiment, not as the default production-like model.
Consumer Rules
Kafka consumers must be idempotent.
Consumer code must tolerate duplicate messages.
Every consumed event must have a stable event ID.
Recommended payload metadata:
{
  "event_id": "uuid",
  "event_type": "orders.created",
  "aggregate_id": "123",
  "occurred_at": "2026-05-06T00:00:00Z",
  "schema_version": 1,
  "payload": {}
}
Consumer-side deduplication should be implemented using a processed_events table or an equivalent idempotency mechanism.
Retry and DLQ Rules
Failed consumer processing must not block the whole topic indefinitely.
Implement:
retry topic;
dead-letter topic;
error metadata;
attempt count;
original topic;
original partition;
original offset;
exception class;
exception message;
failed_at timestamp.
Laravel Implementation Rules
Use Artisan commands for long-running workers:
php artisan outbox:dispatch
php artisan kafka:consume
Use service classes for business operations.
Do not place Kafka logic directly inside controllers.
Recommended structure:
app/
  Console/Commands/
    DispatchOutboxCommand.php
    ConsumeKafkaCommand.php
  Services/
    Orders/
      CreateOrderService.php
    Outbox/
      OutboxWriter.php
      OutboxDispatcher.php
      ShardResolver.php
    Kafka/
      KafkaProducer.php
      KafkaConsumer.php
      KafkaMessageFactory.php
  Models/
    OutboxMessage.php
    OutboxOffset.php
    ProcessedEvent.php
Testing Rules
The project must include tests for failure scenarios, not only happy paths.
Required tests:
Business transaction rollback must not produce an outbox message.
Business transaction commit must produce exactly one outbox message.
Dispatcher crash before Kafka confirmation must not advance offset.
Dispatcher crash after Kafka send but before offset update may produce duplicate Kafka messages.
Consumers must handle duplicates idempotently.
Multiple dispatchers must not process the same shard concurrently.
ID gaps must not break dispatcher correctness.
Out-of-order PostgreSQL commits must not cause permanent message loss.
Observability Rules
Add logs and metrics for:
outbox pending count;
dispatcher batch size;
dispatcher lag;
current shard offsets;
Kafka send failures;
consumer failures;
retry count;
DLQ count;
processing latency.
Use structured logs.
Documentation Rules
Every Kafka-related implementation must document:
delivery guarantees;
known failure modes;
duplicate handling;
ordering assumptions;
selected PHP Kafka client limitations;
PostgreSQL assumptions;
how to run local tests.