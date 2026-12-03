# Gregor

Gregor is a trusted local-development Spring Boot webhook delivery service. Apache Camel routes accept JSON events, publish Confluent-framed Avro through Kafka, and send signed HTTP webhooks. Cassandra stores delivery attempts and dead-letter occurrences.

## Run locally

Start the single-node Kafka, Confluent Schema Registry, and Cassandra stack, then start Gregor:

```bash
docker compose up -d --wait
bash ./gradlew bootRun
```

Gregor creates the Cassandra keyspace and tables on first persistence access, not at application startup. The local Cassandra data center is `datacenter1`. Include a port in an explicit contact point to use a non-default port. A host without a port uses `9042`.

| Environment variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:${KAFKA_PORT:9092}` |
| `KAFKA_PORT` | `9092` |
| `SCHEMA_REGISTRY_URL` | `http://localhost:${SCHEMA_REGISTRY_PORT:8081}` |
| `SCHEMA_REGISTRY_PORT` | `8081` |
| `CASSANDRA_CONTACT_POINTS` | `localhost:${CASSANDRA_PORT:9042}` |
| `CASSANDRA_PORT` | `9042` |
| `CASSANDRA_KEYSPACE` | `gregor` |
| `WEBHOOK_TENANT_ID` | `00000000-0000-0000-0000-000000000001` |
| `WEBHOOK_ENDPOINT_ID` | `00000000-0000-0000-0000-000000000002` |
| `WEBHOOK_RECEIVER_URL` | `http://localhost:8080/api/mocked-webhook-receiver` |
| `WEBHOOK_SIGNING_SECRET` | Bundled local development secret |
| `WEBHOOK_CONNECTION_TIMEOUT` | `2s` |
| `WEBHOOK_RESPONSE_TIMEOUT` | `5s` |
| `WEBHOOK_RECEIVER_TIMESTAMP_TOLERANCE` | `5m` |
| `WEBHOOK_MAXIMUM_ATTEMPTS` | `4` |
| `KAFKA_LISTENER_CONCURRENCY` | `1` |
| `KAFKA_SOURCE_CONCURRENCY` | `KAFKA_LISTENER_CONCURRENCY` |
| `KAFKA_RETRY_CONCURRENCY` | `KAFKA_LISTENER_CONCURRENCY` |
| `KAFKA_DELIVERY_ATTEMPT_CONCURRENCY` | `KAFKA_LISTENER_CONCURRENCY` |
| `KAFKA_DEAD_LETTER_CONCURRENCY` | `KAFKA_LISTENER_CONCURRENCY` |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `4500000` |
| `KAFKA_RETRY_TOPIC_RETENTION` | `7d` |
| `KAFKA_DEAD_LETTER_TOPIC_RETENTION` | `30d` |

Camel and Spring Kafka topic administration use the bound `spring.kafka.bootstrap-servers` list by default. It takes its default from `KAFKA_BOOTSTRAP_SERVERS` and accepts a comma-separated value or an indexed list. Gregor starts six Kafka consumers by default: one for source, one for each of the three retry topics, one for delivery attempts, and one for dead letters. Consumer counts must be positive integers. Role-specific settings override the shared per-route count. `KAFKA_RETRY_CONCURRENCY` applies to each retry topic separately. The six topics each have 12 partitions by default.

`WEBHOOK_MAXIMUM_ATTEMPTS` must be from `1` through `4`. `KAFKA_MAX_POLL_INTERVAL_MS` must exceed `3900000`. The maximum permitted eligibility wait is this poll interval minus five minutes. The default poll interval is 75 minutes, and the default maximum permitted wait is 70 minutes. Camel's Kafka client idle connection timeout follows the poll interval. `KAFKA_RETRY_TOPIC_RETENTION` must exceed `1h`.

`KAFKA_DEAD_LETTER_TOPIC_RETENTION` must be at least `1ms`. Use ISO-8601 for fractional values, such as `PT0.0015S`. Gregor keeps exact fractional deadlines for new Cassandra occurrences and rounds dead-letter topic retention up to whole milliseconds at topic creation. Cassandra TTL rounds up to whole seconds and adds three seconds of padding. The maximum TTL is `630720000s`, including the padding. Cassandra's storage cap is `2038-01-19T03:14:06Z`; Gregor reserves one second for clock skew. Unsupported retention fails startup.

## Ingest an event

`POST /api/events` is a local-development facility. It accepts a nonblank `eventType` and any non-null JSON payload.

```bash
curl --include \
    --request POST \
    --header 'Content-Type: application/json' \
    --data '{"eventType":"order.created","payload":{"orderId":"123"}}' \
    http://localhost:8080/api/events
```

Kafka acknowledgement occurs before the API returns a `202 Accepted` response:

```json
{"eventId":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}
```

Invalid JSON or request fields return `400`. Unconfirmed publication returns `503`. Each accepted request creates a new event ID. Webhook delivery is at least once: failures before a source or retry offset commits can deliver the same event again with the same `webhook-id`.
Receivers must handle duplicate deliveries idempotently. Attempt persistence ignores a duplicate `(event_id, attempt_number)` row.

## Delivery state and attempt numbering

Each consumption of a valid source or retry record performs at most one HTTP request. The attempt number is the incoming `deliveryAttemptCount + 1`. The attempt audits the incoming `retryCount` and `replayCount`. Terminal audits are published after dead-letter acknowledgement with `deadLettered=true`. Other audits have `deadLettered=false`.

HTTP `2xx` succeeds. Connection failures, timeouts, invalid responses, returned `1xx` statuses, `408`, `429`, and `5xx` are retryable. Redirects and other `4xx` responses are permanent failures.

The delivery result route schedules a successor only after a retryable failure below the attempt limit and with a higher tier available. The maximum defaults to 4 and accepts 1–4. The successor increments `retryCount`, carries the completed `deliveryAttemptCount`, and is keyed by `endpointId`. The envelope count selects the tier regardless of the incoming Kafka topic.

| Successor `retryCount` | Topic | Delay |
|---:|---|---|
| 1 | `webhook-events-retry-1m` | 1 minute |
| 2 | `webhook-events-retry-10m` | 10 minutes |
| 3 | `webhook-events-retry-1h` | 1 hour |

For a retry successor, `nextEligibleAt` is the HTTP completion time plus the tier delay, truncated to millisecond precision. Success produces no successor. Permanent failures and retryable failures with no attempt budget or higher tier are terminal and do not schedule another retry. The dead-letter topic receives the completed Avro `WebhookEvent` keyed by `endpointId`. It preserves the original identity, creation time, payload bytes, retry and replay counts, and nullable `nextEligibleAt`. Only `deliveryAttemptCount` increases. The record contains no signing secret, signature, or added failure metadata.

The `webhook-events`, `webhook-events-retry-1m`, `webhook-events-retry-10m`, and `webhook-events-retry-1h` consumers require a `KafkaManualCommit` in `KafkaConstants.MANUAL_COMMIT` before decoding. Missing or wrong-type metadata fails processing without waiting, calling the receiver, publishing downstream records, or committing the offset. The final commit step also fails if the handle is missing or invalid.

The source consumer routes directly to the shared delivery path. It ignores `nextEligibleAt`. A source record with a future `nextEligibleAt` does not wait.

Before every HTTP request, the shared delivery path rejects these impossible states:

- `deliveryAttemptCount < 0`
- `retryCount < 0`
- `replayCount < 0`
- `deliveryAttemptCount >= WEBHOOK_MAXIMUM_ATTEMPTS`

For a source record, rejection writes one sanitized ERROR log line with the event, tenant, endpoint, all three counters, and the configured maximum. The source offset then commits without an HTTP request or any downstream publication.

Each retry consumer first checks the same impossible states. It also rejects a retry envelope when `nextEligibleAt` is null or later than the current time plus the maximum permitted wait. A topic and `retryCount` mismatch is valid. Rejection writes one sanitized ERROR log line. It does not include the payload or signing secret. The retry consumer then commits and discards the record. It produces no HTTP request or downstream record.

An accepted retry record waits synchronously until `nextEligibleAt`. A due or overdue record proceeds without waiting, including after startup or partition assignment. Pending retries survive worker restart within Kafka retention and retain their stored eligibility and counters. An interrupted wait restores the interrupt flag, fails processing, and leaves the offset uncommitted. Redelivery evaluates eligibility again.

Later source records on the same partition and endpoint can pass a pending retry. Endpoint keys provide no FIFO ordering across topics. A synchronous eligibility wait blocks every partition assigned to that retry consumer, but does not block other consumers or groups.

## Publication order and redelivery

For source and retry records, publication and commit order depend on the HTTP result:

| Result | Order |
|---|---|
| Success | HTTP → attempt acknowledgement → commit |
| Scheduled retry | HTTP → attempt acknowledgement → retry acknowledgement → commit |
| Terminal failure | HTTP → dead-letter acknowledgement → attempt acknowledgement → commit |

Two separate consumers persist attempts and dead-letter occurrences in Cassandra. Delivery offset commits do not wait for either database write.

A failed dead-letter send stops processing before the audit. If processing fails before the dead letter becomes durable, there is no guarantee that the first outcome is recorded. If Kafka stores the dead letter but its acknowledgement is lost, or if processing fails after dead-letter acknowledgement and before commit, redelivery can publish another dead letter for the same `(eventId, replayCount)`.

A failure before the attempt becomes durable can leave the first physical request without an audit row. An attempt acknowledgement lost after storage or a subsequent offset-commit failure can also duplicate audit publications. A failed attempt publication does not schedule a retry. A failure after Kafka acknowledges the attempt but before the retry becomes durable can repeat HTTP despite the durable attempt record.

If Kafka stores a retry but its acknowledgement is lost, or if Kafka acknowledges the retry but the consumed offset does not commit, redelivery can publish another copy of the same logical successor. Copies have the same event ID and counters but can have different eligibility times. They can produce duplicate delayed HTTP requests and further duplicate successors. A later success does not cancel a published retry.

Redelivery, including after a consumer restart, can repeat HTTP with the same `webhook-id` and logical attempt number. The route uses the new HTTP result. A success on redelivery publishes no new dead letter and does not cancel one already stored. Cassandra keeps the first inserted audit for each `(event_id, attempt_number)` even when a repeated attempt has a different outcome or flag. It does not prevent HTTP requests or deduplicate Kafka records. Receivers must handle repeated IDs idempotently.

## Inspect attempts

Replace the keyspace and event ID with the values to inspect. Optionally add `AND attempt_number = 1` to select one attempt.

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT event_id, attempt_number, attempt_id, tenant_id, endpoint_id, event_type, outcome, http_status, latency_ms, attempted_at, retry_count, replay_count, dead_lettered, details FROM gregor.delivery_attempt WHERE event_id = 00000000-0000-0000-0000-000000000010;'
```

Cassandra stores typed audit fields and a frozen map of text values in `details`. HTTP failures have `{"type":"HTTP_FAILURE"}` with the status and outcome in separate columns. Transport failures use a null status and record a failure category, exception class, and fixed message. Gregor stores neither the request payload nor the receiver body in the audit. Attempt rows have no TTL.

## Kafka and schema registry

The registry stores its schemas in the one-partition, compacted `_schemas` topic on the Kafka volume. Gregor publishes Confluent Avro values with magic byte `0`, a numeric writer schema ID, and binary datum bytes, using `<topic>-value` subjects. Decoding uses the exact writer ID and any pinned reference versions, not the latest schema. Keep those schema IDs and versions available for as long as records or stored occurrences need decoding. Gregor adds only its generated `WebhookEvent`, `DeliveryAttempt`, and `DeliveryOutcome` classes to Avro's default trust policy.

```bash
curl -fsS http://localhost:${SCHEMA_REGISTRY_PORT:-8081}/subjects
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic _schemas
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group webhook-events-dead-letter
```

Gregor uses these retention settings when creating topics. Changing `KAFKA_RETRY_TOPIC_RETENTION` or `KAFKA_DEAD_LETTER_TOPIC_RETENTION` does not change `retention.ms` on existing topics. The dead-letter override still applies to deadlines for newly stored Cassandra occurrences.

| Topic | Retention at creation | Producer | Consumer group |
|---|---|---|---|
| `webhook-events` | 7 days | `POST /api/events` | Source delivery (`webhook-events`) |
| `persist-delivery-attempt` | 30 days | Delivery result route | Cassandra persistence (`persist-delivery-attempt`) |
| `webhook-events-retry-1m` | Configured retry retention (`7d` by default) | Delivery result route | Time-gated 1-minute tier (`webhook-events-retry-1m`) |
| `webhook-events-retry-10m` | Configured retry retention (`7d` by default) | Delivery result route | Time-gated 10-minute tier (`webhook-events-retry-10m`) |
| `webhook-events-retry-1h` | Configured retry retention (`7d` by default) | Delivery result route | Time-gated 1-hour tier (`webhook-events-retry-1h`) |
| `webhook-events-dead-letter` | Configured dead-letter retention (`30d` by default) | Delivery result route | Cassandra persistence (`webhook-events-dead-letter`) |

Application topics use 12 default partitions and replication factor 1.

## Dead-letter occurrence storage

Cassandra keeps one canonical occurrence per `(event_id, replay_count)` and a locator for its distinct occurrence ID. One conditional write creates both rows with the same TTL. The occurrence stores the consumed Kafka record's metadata timestamp at millisecond precision, the numeric writer schema ID, the original datum bytes without the Confluent prefix, and the exact deadline. The deadline is the Kafka timestamp plus the dead-letter retention configured at first storage. Replay acceptance starts as false. Gregor stores no schema JSON, Kafka headers, or signing material in the occurrence and does not call the receiver when consuming a dead letter.

Each persistence group commits its own offset only after a confirmed Cassandra write or confirmation of its existing first write. A valid dead letter at or past its deadline can commit without a write. Redelivery or a retention configuration change does not rewrite an existing row or its deadline or refresh its TTL. After physical expiry a distinct publication with a newer, still-retained timestamp can establish a new first write. At the same retention setting the original expired publication still skips the write.

On reconnect or resume, each persistence consumer retries the pending record before later records on the partition. A process restart uses broker commits or the earliest retained offset if the commit is missing or out of range. A persistently invalid record blocks its partition while retained. Gregor does not skip or quarantine failed records.

The application excludes occurrences at and after the exact deadline. The latest retained lookup selects the highest retained replay count regardless of timestamps or replay acceptance. Cassandra TTL expires the canonical and locator rows independently of Gregor. Raw CQL visibility can outlast the exact application deadline, and compaction can lag. Kafka retention independently expires log segments. Keep Gregor, the Kafka broker, and Cassandra clocks synchronized within one second. For append-time topics, the broker clock sets the timestamp used to calculate the occurrence deadline.

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT bucket, row_id, replay_count, occurrence_id, writer_schema_id, dead_lettered_at, expires_epoch_second, expires_nano, TTL(writer_schema_id) FROM gregor.dead_letter_occurrence LIMIT 10;'
```

Gregor exposes no public dead-letter or replay endpoint.

## Reset local data

Stop Gregor. **This reset deletes Kafka records, broker offsets, registry schemas, and Cassandra rows.**

```bash
docker compose down -v --remove-orphans
docker compose up -d --wait
```

## Tests

Run the full suite after the destructive reset:

```bash
bash ./gradlew clean test
```

Run the focused offline checks without Kafka, Registry, or Cassandra. Offline fixtures pin the broker addresses and disable route auto-start and Kafka topic creation:

```bash
bash ./gradlew test --tests 'gregor.avro.*' --tests 'gregor.component.*' --tests 'gregor.config.*' --tests 'gregor.controller.*' --tests 'gregor.route.*' --tests 'gregor.service.*'
```

Run just the integration checks after the same destructive reset. Live fixtures use the same `KAFKA_BOOTSTRAP_SERVERS` (or `KAFKA_PORT` fallback) for Gregor and test clients:

```bash
bash ./gradlew test --tests 'gregor.integration.*'
```

## Local receiver and signatures

`POST /api/mocked-webhook-receiver` is a local-development facility. It reads the request body without modification and verifies the `webhook-id`, `webhook-timestamp`, and
`webhook-signature` headers. A valid, current Standard Webhooks `v1` HMAC-SHA256 signature returns `204 No Content`. Missing, malformed, nonmatching, stale, or future signature metadata returns an
empty `401 Unauthorized` response. The default timestamp tolerance is five minutes in either direction, including the boundary.

## Safety boundaries

The application listens on port `8080` by default. Both application HTTP endpoints are reachable without application authentication or authorization. Use Gregor only for trusted local development. Do not expose it or the local Kafka, Registry, Cassandra, and management services to untrusted networks. The bundled signing secret is not for production.

Restrict access to the Kafka and Cassandra payload stores to trusted local operators. Keep exchange body and message history body logging off. Do not trace payloads, raw registry responses, bound CQL values, or database and Kafka protocol traffic.
