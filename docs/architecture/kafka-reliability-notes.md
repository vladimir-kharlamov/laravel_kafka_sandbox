# Kafka Reliability Notes
## Status
This document is the long-form architectural reference for the Laravel 10 + PostgreSQL + Kafka reliability testbed.

Implementation rules for Codex are defined in:
- ../../AGENTS.md
This document explains why the project uses transactional outbox, append-only outbox storage, per-shard offsets, idempotent consumers, retry/DLQ, and reliability tests.

## Main idea
Use transactional outbox to avoid unsafe dual-write between PostgreSQL and Kafka.
## Source notes
1. Purpose
This document defines the architecture for a Laravel 10 test project focused on reliable high-load Kafka integration.
The main goal is to test and implement a safe message publishing flow from PostgreSQL to Kafka without unsafe dual-write logic.
Unsafe dual-write means this pattern:
Save business data to PostgreSQL.
Commit transaction.
Send Kafka message separately.
This is unsafe because the application can crash after PostgreSQL commit but before Kafka send. In that case, business data exists, but the Kafka event is lost.
The project must instead use the transactional outbox pattern.
2. Core Architecture
Main flow:
Laravel service starts PostgreSQL transaction.
Business data is written to domain tables.
Kafka event is inserted into outbox_messages inside the same transaction.
Transaction commits.
Separate outbox dispatcher reads committed outbox rows.
Dispatcher sends events to Kafka.
Dispatcher advances processing offset only after Kafka confirms delivery.
Kafka consumer processes events idempotently.
The outbox table is the durable boundary between PostgreSQL and Kafka.
Laravel domain services must not send Kafka messages directly.
3. Why Transactional Outbox Is Required
The transactional outbox solves this problem:
Business state and event state must be committed atomically.
Correct operation:
Business change and outbox event are saved in the same DB::transaction() block.
If transaction rolls back:
No business data.
No outbox event.
No Kafka event.
If transaction commits:
Business data exists.
Outbox event exists.
Kafka dispatcher can later deliver the event.
This guarantees that Kafka delivery can be retried even if the application crashes after the business transaction.
4. PostgreSQL MVCC Problem
PostgreSQL uses MVCC.
When a row is updated, PostgreSQL creates a new row version. Old versions remain until vacuum removes them.
Because of that, an outbox implementation based on status updates can create table bloat.
Problematic model:
status = NEW
status = PROCESSING
status = SENT
Each update creates extra row versions.
Under high load this increases:
table size;
index size;
vacuum pressure;
query latency;
database write amplification.
Therefore, the preferred architecture is append-only outbox plus separate offset table.
5. Preferred Outbox Model
The outbox_messages table should be append-only.
Do not update every message after successful Kafka delivery.
Instead, use a separate table:
outbox_offsets
It stores processing progress per shard.
Example concept:
outbox_messages contains immutable event rows.
outbox_offsets contains mutable dispatcher progress.
Only one offset row is updated per processed batch, not every outbox message.
This significantly reduces PostgreSQL update pressure.
6. Required Tables
The project should contain at minimum:
orders
Test business table.
outbox_messages
Durable event table.
outbox_offsets
Per-shard processing progress.
processed_events
Consumer-side idempotency table.
Optional later tables:
failed_events
consumer_offsets_debug
dlq_messages
7. Outbox Message Fields
Recommended fields for outbox_messages:
event_id
Stable UUID. Used for idempotency.
id
Monotonic numeric ID used for dispatcher ordering.
Important: do not assume this ID is gapless.
shard_id
Numeric shard used by dispatcher workers.
topic
Kafka topic name.
key
Kafka message key.
partitioning_key
Stable logical key used to assign shard and preserve order for one entity.
event_type
Example: orders.created.
schema_version
Payload schema version.
payload
JSONB event payload.
headers
Optional metadata.
txid
PostgreSQL transaction identifier or transaction visibility marker.
occurred_at
Business event time.
created_at
Outbox row creation time.
8. Offset Table Fields
Recommended fields for outbox_offsets:
shard_id
Primary key.
last_processed_id
Last successfully delivered outbox ID for this shard.
last_processed_txid
Optional metadata for txid-aware processing.
updated_at
Last offset update time.
The dispatcher reads messages where:
shard_id = current shard
and
id > last_processed_id
Then it sends the batch to Kafka.
Only after Kafka delivery confirmation, the dispatcher updates last_processed_id.
9. Sharding Rules
Sharding is required for dispatcher parallelism.
Without sharding, one dispatcher worker becomes the bottleneck.
With sharding, several workers can process different shards independently.
Shard must be calculated from stable partitioning_key.
Example logic:
shard_id = hash(partitioning_key) % OUTBOX_SHARD_COUNT
Important rule:
Messages with the same partitioning_key must always go to the same shard.
This preserves order for one logical entity, for example one order or one user.
10. Dispatcher Locking
Multiple dispatcher workers must not process the same shard at the same time.
Use PostgreSQL row-level locking on outbox_offsets.
Recommended locking strategy:
```sql
SELECT *
FROM outbox_offsets
ORDER BY shard_id
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

Meaning:
FOR UPDATE locks selected offset row.
SKIP LOCKED allows other workers to skip already locked shards.
This allows safe parallel processing.
11. Kafka Producer Rules
Kafka producer must not be treated as durable until Kafka confirms delivery.
Async producer APIs can buffer messages in memory.
If the worker crashes before flush or delivery callback, buffered messages may be lost.
Therefore:
Dispatcher must send messages.
Dispatcher must wait for Kafka confirmation.
Dispatcher must update outbox_offsets only after successful delivery.
The selected PHP Kafka client must be checked for:
delivery reports;
flush behavior;
error handling;
idempotent producer support;
Kafka transaction support;
headers;
message key support;
partitioning behavior.
Recommended first client to evaluate:
ext-rdkafka / php-rdkafka
Laravel wrappers may be added later, but low-level behavior must be understood first.

Current selected producer client:
ext-rdkafka / php-rdkafka is available in the Docker app image.
Detected local versions:
php-rdkafka extension 6.0.5.
librdkafka runtime 2.0.2.

Current producer guarantee:
PostgreSQL outbox plus Kafka delivery confirmation plus idempotent consumer.
Kafka transactions are not implemented in the current producer abstraction.
Do not treat this as exactly-once end-to-end delivery.

Selected client capabilities:
- delivery reports: supported through RdKafka\Conf::setDrMsgCb;
- flush timeout: supported through RdKafka\Producer::flush(timeout_ms);
- idempotent producer support: configured with enable.idempotence=true, acks=all, and retries;
- transaction support: transaction methods exist on RdKafka\Producer, but this project does not use them yet;
- headers support: supported through RdKafka\ProducerTopic::producev headers;
- custom message key support: supported through producev key;
- custom partitioning key: represented as message key and partitioning_key header for the dispatcher producer path.

12. Kafka Transactions
Kafka transactional API is useful when supported properly by the client.
However, the project must not fake Kafka transaction support.
If the PHP client supports Kafka transactions reliably, the dispatcher may use:
begin Kafka transaction;
produce batch;
commit Kafka transaction;
update outbox offset after success.
If reliable Kafka transaction support is not available or too complex for the first version, use:
explicit delivery confirmation;
idempotent producer settings if available;
idempotent consumer design;
outbox offset update only after confirmed Kafka delivery.
The project should document which guarantee is actually implemented.
13. PostgreSQL Commit Order Risk
Do not assume that PostgreSQL row ID order equals transaction commit order.
Dangerous scenario:
Transaction A inserts outbox row with ID 10 but does not commit yet.
Transaction B inserts outbox row with ID 11 and commits earlier.
Dispatcher sees ID 11 and advances offset to 11.
Transaction A later commits.
If dispatcher only reads id > 11, event ID 10 is permanently skipped.
This is a serious reliability bug.
Therefore, txid-aware or visibility-aware processing must be tested.
14. PostgreSQL Sequence Gap Risk
Do not assume PostgreSQL sequences are gapless.
nextval() can create gaps when transactions roll back.
Therefore, dispatcher correctness must not depend on dense IDs without gaps.
The architecture must handle:
rolled back inserts;
missing IDs;
out-of-order commits;
worker crashes.
The uploaded source document proposed avoiding auto-increment and using sequence manually, but this must be treated carefully: PostgreSQL sequences can still have gaps.
15. Recommended Development Modes
The project should support at least two dispatcher modes.
Mode 1: simple offset mode.
Purpose:
easy MVP;
basic outbox dispatching;
good for understanding the flow.
Limitation:
may not be safe against out-of-order PostgreSQL commits unless extra safeguards are added.
Current v1 dispatcher uses this simple per-shard offset mode:
lock one outbox_offsets row with FOR UPDATE SKIP LOCKED;
read outbox_messages for that shard where id > last_processed_id;
send the selected batch to Kafka;
advance only outbox_offsets.last_processed_id after Kafka delivery confirmation.
It does not update outbox_messages rows and does not use NEW/SENT/PROCESSING statuses.
Known limitation:
this mode can still miss an older outbox row that commits after a newer row has already advanced the shard offset.
Txid-safe or visibility-aware dispatching is required before treating this as fully protected against out-of-order PostgreSQL commits.
Mode 2: txid-safe mode.
Purpose:
test advanced reliability;
avoid permanent skips when transactions commit out of ID order.
This mode should be added after MVP.
16. Laravel Code Organization
Do not put Kafka logic into controllers.
Use services and Artisan commands.
Recommended structure:
app/Console/Commands/DispatchOutboxCommand.php
Runs outbox dispatcher.
app/Console/Commands/ConsumeKafkaCommand.php
Runs Kafka consumer.
app/Console/Commands/OutboxStatsCommand.php
Shows outbox lag and shard offsets.
app/Services/Orders/CreateOrderService.php
Creates test business entity and writes outbox event in one transaction.
app/Services/Outbox/OutboxWriter.php
Writes outbox messages.
app/Services/Outbox/OutboxDispatcher.php
Reads outbox batches and sends to Kafka.
app/Services/Outbox/ShardResolver.php
Calculates shard ID from partitioning key.
app/Services/Kafka/KafkaProducerContract.php
Producer interface.
app/Services/Kafka/RdKafkaProducer.php
Concrete Kafka producer implementation.
app/Services/Kafka/KafkaOutboundMessage.php
DTO for outbound Kafka messages.
app/Models/Order.php
Test business model.
app/Models/OutboxMessage.php
Outbox event model.
app/Models/OutboxOffset.php
Offset model.
app/Models/ProcessedEvent.php
Consumer idempotency model.
17. Business Test Domain
Use simple order domain.
Tables:
orders
Events:
orders.created
orders.paid
orders.cancelled
Main first use case:
Create order.
Inside one PostgreSQL transaction:
insert row into orders;
insert event into outbox_messages.
No Kafka call inside this transaction.
18. Consumer Rules
Kafka consumers must be idempotent.
At-least-once delivery can produce duplicates.
Duplicates can happen when:
dispatcher sends to Kafka but crashes before offset update;
Kafka retries delivery;
consumer processes message but crashes before committing Kafka offset;
network errors occur.
Every event must contain stable event_id.
Consumer must store processed event_id in processed_events.
Processing algorithm:
start DB transaction;
check if event_id exists in processed_events;
if exists, skip business processing;
if not exists, process event;
insert event_id into processed_events;
commit DB transaction;
commit Kafka consumer offset only after successful DB commit.
19. Event Envelope
Kafka messages should use a stable envelope.
Required fields:
event_id
UUID.
event_type
Example: orders.created.
aggregate_type
Example: order.
aggregate_id
Example: order ID.
occurred_at
Timestamp.
schema_version
Integer.
payload
Business data.
Recommended example shape:
```json
{
  "event_id": "uuid",
  "event_type": "orders.created",
  "aggregate_type": "order",
  "aggregate_id": 123,
  "occurred_at": "ISO-8601 timestamp",
  "schema_version": 1,
  "payload": "order-specific JSON"
}
```
20. Retry and DLQ
Consumer failures must not block the whole topic forever.
The project should support:
main topic;
retry topic;
dead-letter topic.
Example topics:
orders.created
orders.created.retry
orders.created.dlq
Retry metadata should include:
original topic;
original partition;
original offset;
event ID;
attempt count;
exception class;
exception message;
failed timestamp;
original payload.
After max attempts, message goes to DLQ.
21. Required Artisan Commands
Minimum commands:
php artisan outbox:dispatch
Runs outbox dispatcher.
php artisan kafka:consume orders.created
Runs consumer for topic.
php artisan outbox:stats
Shows outbox health and lag.
Optional commands:
php artisan kafka:produce-test
Sends direct test message.
php artisan kafka:dlq:inspect
Reads DLQ messages.
php artisan kafka:topics:init
Creates required Kafka topics if supported by local tooling.
22. Required Tests
The project must include reliability tests, not only happy path tests.
Required tests:
Business transaction rollback must not create outbox message.
Business transaction commit must create outbox message.
Kafka must not be called directly from business service.
Dispatcher must not update offset before Kafka delivery confirmation.
Dispatcher crash before Kafka confirmation must not advance offset.
Dispatcher crash after Kafka send but before offset update may create duplicate Kafka message.
Consumer must process duplicate event only once.
Multiple dispatchers must not process the same shard concurrently.
ID gaps must not break dispatcher correctness.
Out-of-order PostgreSQL commits must not cause permanent event loss.
Retry topic must receive failed messages before DLQ.
DLQ must receive messages after max attempts.
23. Observability Requirements
The project must expose enough information to understand reliability state.
Log structured events for:
outbox message created;
dispatcher batch selected;
Kafka send started;
Kafka send confirmed;
Kafka send failed;
offset updated;
consumer event received;
consumer duplicate skipped;
consumer processing failed;
message sent to retry;
message sent to DLQ.
Metrics or stats should show:
total outbox rows;
max outbox ID;
last processed ID per shard;
lag per shard;
oldest unprocessed message age;
Kafka send failure count;
consumer failure count;
DLQ count.
24. Docker Requirements
Local environment should include:
Laravel app container;
PostgreSQL;
Kafka broker;
Kafka UI;
optional Redis;
optional test runner container.
The Docker environment must allow:
running migrations;
running tests;
starting dispatcher;
starting consumer;
viewing topics in Kafka UI;
resetting local state easily.
25. MVP Scope
MVP is complete when:
Laravel 10 runs in Docker.
PostgreSQL is connected.
Kafka is connected.
orders table exists.
outbox_messages table exists.
outbox_offsets table exists.
processed_events table exists.
Creating an order writes both order and outbox event in one transaction.
outbox:dispatch sends event to Kafka.
Offset advances only after Kafka delivery confirmation.
kafka:consume reads event.
Consumer stores event_id in processed_events.
Duplicate event is skipped.
At least five reliability tests exist.
26. Implementation Order
Recommended order:
Create Docker environment.
Install Laravel 10.
Configure PostgreSQL.
Add basic orders domain.
Add outbox_messages and outbox_offsets.
Implement OutboxWriter.
Add tests for transaction commit and rollback.
Install and configure Kafka client.
Implement Kafka producer abstraction.
Add Kafka smoke test.
Implement outbox dispatcher v1.
Add shard locking.
Add consumer.
Add consumer idempotency.
Add retry topic.
Add DLQ topic.
Add observability command.
Add txid-safe dispatcher experiment.
Add load/reliability tests.
Document final guarantees and limitations.
27. Rules for Codex
When generating code for this project, follow these rules:
Use Laravel 10 conventions.
Use PostgreSQL as primary database.
Use Kafka as message broker.
Use transactional outbox for all business events.
Do not send Kafka messages directly from controllers or domain services.
Outbox writes must happen inside the same DB::transaction() as business writes.
Outbox table should be append-only.
Avoid per-message status updates.
Use outbox_offsets for dispatcher progress.
Update offset only after Kafka delivery confirmation.
Use shard-based dispatcher parallelism.
Use stable partitioning_key.
Preserve order for messages with the same partitioning_key.
Use idempotent consumers.
Use processed_events to deduplicate consumed events.
Do not assume PostgreSQL sequence IDs are gapless.
Do not assume outbox ID order equals transaction commit order.
Add tests for failure cases.
Document delivery guarantees and known limitations.
Prefer explicit, readable service classes over hidden framework magic.
Do not hide Kafka behavior behind unexplained abstractions.
28. Known Risks and Open Questions
Need to verify selected PHP Kafka client support for:
delivery reports;
flush timeout;
idempotent producer;
Kafka transactions;
consumer offset commit control;
message headers.
Need to verify PostgreSQL txid-safe strategy for the specific PostgreSQL version used in Docker.
Need to decide whether MVP should implement Kafka transactions immediately or first use delivery confirmation plus idempotent consumer.
Need to define retention policy for outbox_messages.
Need to define cleanup strategy for old processed outbox rows.
Need to define cleanup strategy for processed_events.
Need to define exact retry delay strategy.
Need to define whether retry is implemented through separate topics or delayed queue simulation.
29. Final Architectural Rule
The project is not just a Kafka demo.
It is a reliability testbed.
Every implementation decision must answer this question:
What happens if the process crashes at this exact point?
If the answer causes message loss, permanent skip, or non-idempotent duplicate processing, the design is not acceptable.
