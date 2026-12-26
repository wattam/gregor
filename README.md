# Gregor

Gregor is a trusted local-development Spring Boot webhook delivery service. Apache Camel routes accept JSON events, publish Confluent-framed Avro through Kafka, and send signed HTTP webhooks. Cassandra stores delivery attempts, endpoint health, circuit breaker state, endpoint lifecycle state, dead-letter occurrences, and replay commands.

**A Cassandra outage pauses webhook delivery for every endpoint.** The pause uses no retry budget. See [Lifecycle enforcement](#lifecycle-enforcement).

## Run locally

Start the single-node Kafka, Confluent Schema Registry, and Cassandra stack, then start Gregor:

```bash
docker compose up -d --wait
bash ./gradlew bootRun
```

Gregor creates the Cassandra keyspace, tables, health signal and probe claim types, replay index, and two endpoint health indexes on first storage access. The relay's first tick can trigger initialization. The local Cassandra data center is `datacenter1`. Include a port in an explicit contact point to use a non-default port. A host without a port uses `9042`.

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
| `WEBHOOK_CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `5` |
| `WEBHOOK_CIRCUIT_BREAKER_FAILURE_WINDOW` | `24h` |
| `WEBHOOK_CIRCUIT_BREAKER_COOLDOWN` | `1m` |
| `WEBHOOK_CIRCUIT_BREAKER_HALF_OPEN_SUCCESS_THRESHOLD` | `1` |
| `WEBHOOK_CIRCUIT_BREAKER_HALF_OPEN_MAXIMUM_PROBES` | `1` |
| `WEBHOOK_AUTOMATIC_DISABLEMENT_ENABLED` | `false` |
| `WEBHOOK_AUTOMATIC_DISABLEMENT_FAILURE_THRESHOLD` | `20` |
| `WEBHOOK_AUTOMATIC_DISABLEMENT_FAILURE_PERIOD` | `24h` |
| `WEBHOOK_LIFECYCLE_WRITES_ENABLED` | `false` |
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

`POST /api/events` is a local-development facility. It accepts a nonblank `eventType` containing only printable ASCII characters and any non-null JSON payload.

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
Receivers must handle duplicate deliveries idempotently. Attempt persistence keeps the first row for each `((tenant_id, event_id, endpoint_id), replay_count, attempt_number)` key.

## Replay a retained dead-letter occurrence

Send a canonical occurrence UUID (uppercase or lowercase) and an empty body. Any body bytes, including whitespace or `{}`, are invalid regardless of content type.

```bash
curl --include --request POST http://localhost:8080/api/dead-letter-occurrences/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa/replay
```

Confirmed Cassandra acceptance returns `202 Accepted` with exactly the original event UUID and the new command UUID:

```json
{"eventId":"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb","replayCommandId":"cccccccc-cccc-cccc-cccc-cccccccccccc"}
```

| Status | Title | Detail |
|---|---|---|
| `400 Bad Request` | Invalid request | An occurrence UUID and an empty request body are required. |
| `404 Not Found` | Occurrence not found | The dead-letter occurrence is unknown or expired. |
| `409 Conflict` | Replay already accepted | A replay was already accepted for this occurrence. |
| `503 Service Unavailable` | Replay admission unavailable | Replay admission could not be confirmed. |

Gregor accepts at most one command per exact retained occurrence. It never substitutes a newer occurrence. Expiry takes precedence over conflict. If a command was accepted, a repeated request returns `409` while its source is retained and `404` at or after expiry. A `503` can leave a durable command if Cassandra applied the write but Gregor could not confirm it. Gregor returns `503` without a write if a retained occurrence has invalid counters, cannot represent the next generation and its full four-attempt budget, or cannot fit the replay, retry, dead-letter, and attempt records in the bundled Kafka budget.

Accepted, acknowledged, and delivered are different states. Admission uses only Cassandra. It makes no HTTP delivery attempt and does not wait for Kafka. A relay scans pending commands one second after startup and then one second after each scan completes, and publishes them to `webhook-events` keyed by `endpointId`. It removes the pending flag and payload only after Kafka acknowledgement and keeps an acceptance marker without payload. An acknowledged Kafka record still has to go through normal delivery. A resend after a missing acknowledgement can be the first Kafka copy or a duplicate. A resend after unconfirmed Cassandra publication can duplicate an acknowledged copy. Copies carry the same command ID and generation and can repeat physical HTTP with the original `webhook-id`.

A pending command retains the original writer schema ID and unframed Avro datum bytes without source TTL. It can publish after the source and locator expire or Gregor restarts. Keep the original writer ID and its pinned Schema Registry references available until the command is no longer pending. Replay state contains no signing credentials or signing headers. The API is unauthenticated and for trusted local use only.

## Delivery state and attempt numbering

Each consumption of a valid source or retry record performs at most one HTTP request. It performs none when the endpoint is disabled, when its lifecycle state cannot be confirmed, when the circuit breaker is `OPEN`, or when it is `HALF_OPEN` and the event has no confirmed probe claim with enough remaining hold. See [Lifecycle enforcement](#lifecycle-enforcement) and [Half-open probes](#half-open-probes). The attempt number is the incoming cumulative `deliveryAttemptCount + 1`. The attempt audits `generationStartAttemptCount`, `retryCount`, and `replayCount`. Terminal audits are published after dead-letter acknowledgement with `deadLettered=true`. Other audits have `deadLettered=false`.

Attempts used in a generation equal `deliveryAttemptCount - generationStartAttemptCount`. Ingest starts generation zero with both counts zero. Replay starts the next generation with its start set to the existing cumulative count and resets `retryCount` to zero and `nextEligibleAt` to null. For example, replaying an occurrence with four completed attempts starts with a fresh budget. With four configured attempts, the replay audits attempts 5 through 8.

HTTP `2xx` succeeds. Connection failures, timeouts, invalid responses, returned `1xx` statuses, `408`, `429`, and `5xx` are retryable. Redirects and other `4xx` responses are permanent failures.

The delivery result route schedules a successor only after a retryable failure below the per-generation attempt limit and with a higher tier available. The maximum defaults to 4 and accepts 1–4. The successor increments `retryCount`, carries the completed `deliveryAttemptCount`, and is keyed by `endpointId`. The envelope count selects the tier regardless of the incoming Kafka topic.

| Successor `retryCount` | Topic | Delay |
|---:|---|---|
| 1 | `webhook-events-retry-1m` | 1 minute |
| 2 | `webhook-events-retry-10m` | 10 minutes |
| 3 | `webhook-events-retry-1h` | 1 hour |

For a retry successor, `nextEligibleAt` is the HTTP completion time plus the tier delay, truncated to millisecond precision. Success produces no successor. Permanent failures and retryable failures with no attempt budget or higher tier are terminal and do not schedule another retry. The dead-letter topic receives the completed Avro `WebhookEvent` keyed by `endpointId`. It preserves the original identity, creation time, payload bytes, generation start, retry and replay counts, nullable `nextEligibleAt`, and nullable replay command ID. Only `deliveryAttemptCount` increases during the attempt. The record contains no signing secret, signature, or added failure metadata.

The `webhook-events`, `webhook-events-retry-1m`, `webhook-events-retry-10m`, and `webhook-events-retry-1h` consumers require a `KafkaManualCommit` in `KafkaConstants.MANUAL_COMMIT` before decoding. Missing or wrong-type metadata fails processing without waiting, calling the receiver, publishing downstream records, or committing the offset. The final commit step also fails if the handle is missing or invalid.

The source consumer routes directly to the shared delivery path. It ignores `nextEligibleAt`. A source record with a future `nextEligibleAt` does not wait.

Before every HTTP request, the shared delivery path rejects these impossible states:

- An `eventType` containing characters outside printable ASCII (`0x20`–`0x7E`).
- A negative cumulative count, generation start, retry count, or replay count.
- A generation start greater than the cumulative count, or a nonzero start in generation zero.
- A cumulative count of `Integer.MAX_VALUE`.
- A count of attempts used in the generation at or above `WEBHOOK_MAXIMUM_ATTEMPTS`.

For a source record, rejection writes one sanitized ERROR log line with the event, tenant, endpoint, counters, and configured maximum. The source offset then commits without an HTTP request or any downstream publication.

Each retry consumer first checks the same impossible states. It also rejects a retry envelope when `nextEligibleAt` is null or later than the current time plus the maximum permitted wait. A topic and `retryCount` mismatch is valid. Rejection writes one sanitized ERROR log line. It does not include the payload or signing secret. The retry consumer then commits and discards the record. It produces no HTTP request or downstream record.

An accepted retry record waits synchronously until `nextEligibleAt`. A due or overdue record proceeds without waiting, including after startup or partition assignment. Pending retries survive worker restart within Kafka retention and retain their stored eligibility and counters. An interrupted wait restores the interrupt flag, fails processing, and leaves the offset uncommitted. Redelivery evaluates eligibility again.

After these checks and any wait, the shared delivery path reads lifecycle state. If that state permits delivery, it then reads the circuit breaker. See [Lifecycle enforcement](#lifecycle-enforcement) and [Delivery enforcement](#delivery-enforcement).

Later source records on the same partition and endpoint can pass a pending retry. Endpoint keys provide no FIFO ordering across topics. A synchronous eligibility wait blocks every partition assigned to that retry consumer, but does not block other consumers or groups.

## Publication order and redelivery

For source and retry records, publication and commit order depend on the lifecycle check, the breaker check, and the HTTP result:

| Result | Order |
|---|---|
| Lifecycle or breaker deferral | Deferral acknowledgement → commit |
| Success | HTTP → attempt acknowledgement → commit |
| Scheduled retry | HTTP → attempt acknowledgement → retry acknowledgement → commit |
| Terminal failure | HTTP → dead-letter acknowledgement → attempt acknowledgement → commit |

Two separate consumers persist delivery results in Cassandra. One persists attempts, updates endpoint health and the circuit breaker, and evaluates automatic disablement when it is enabled. The other persists dead-letter occurrences. Delivery workers also write probe claims before HTTP. Delivery offset commits do not wait for the consumer writes.

A failed dead-letter send stops processing before the audit. If processing fails before the dead letter becomes durable, there is no guarantee that the first outcome is recorded. If Kafka stores the dead letter but its acknowledgement is lost, or if processing fails after dead-letter acknowledgement and before commit, redelivery can publish another dead letter for the same tenant, event, endpoint, and replay generation.

A failure before the attempt becomes durable can leave the first physical request without an audit row. An attempt acknowledgement lost after storage or a subsequent offset-commit failure can also duplicate audit publications. A failed attempt publication does not schedule a retry. A failure after Kafka acknowledges the attempt but before the retry becomes durable can repeat HTTP despite the durable attempt record.

If Kafka stores a retry but its acknowledgement is lost, or if Kafka acknowledges the retry but the consumed offset does not commit, redelivery can publish another copy of the same logical successor. Copies have the same event ID and counters but can have different eligibility times. They can produce duplicate delayed HTTP requests and further duplicate successors. A later success does not cancel a published retry.

A deferral has the same window. If its acknowledgement is lost, or the consumed offset does not commit, redelivery can publish another deferred copy. Each copy can produce its own HTTP request. A failed or unacknowledged deferral makes no HTTP request and leaves the offset uncommitted.

[Half-open probes](#half-open-probes) add two duplicate windows:

- **After probe HTTP:** a crash or failed commit redelivers the record. If its claim is unexpired, the record becomes a deferred copy. That copy can repeat HTTP later, in addition to any retry already published.
- **During a deferral without a slot or with an unconfirmed claim:** a lost acknowledgement or failed commit can create another deferred copy.

Redelivery, including after a consumer restart, can repeat HTTP with the same `webhook-id` and logical attempt number. The route uses the new HTTP result. A success on redelivery publishes no new dead letter and does not cancel one already stored. Cassandra keeps the first inserted audit for each `((tenant_id, event_id, endpoint_id), replay_count, attempt_number)` even when a repeated attempt has a different outcome or flag. It does not prevent HTTP requests or deduplicate Kafka records. Receivers must handle repeated IDs idempotently.

## Logical attempts and physical requests

An attempt row records one logical attempt. Its key is `((tenant_id, event_id, endpoint_id), replay_count, attempt_number)`. The attempt number is cumulative across replay generations. Deduplication is scoped to the generation: Cassandra keeps the first audit for each attempt number within one `replay_count`.

Physical HTTP requests can outnumber attempt rows. Redelivery of a source, retry, or replayed record, or a replay command resend, can repeat a request under the same logical attempt number. Cassandra keeps only the first audit for that number. A failure before attempt publication can leave a physical request with no row. Attempt rows show logical attempt history, not the number of HTTP requests.

Replay acceptance creates no attempt row. Generation `g + 1` continues numbering from the cumulative `deliveryAttemptCount` of the replayed occurrence. For example, with `WEBHOOK_MAXIMUM_ATTEMPTS=2` and a receiver that always returns `503`, generations 0, 1, and 2 audit attempts 1–2, 3–4, and 5–6 with `generation_start_attempt_count` 0, 2, and 4. Only the last attempt of each generation has `dead_lettered=true`. Each generation stores its own dead-letter occurrence with a distinct occurrence ID and exact deadline.

Every physical request carries the same `webhook-id`, the event ID, across retries, redeliveries, and replays. Each request reads the clock when it is sent, sets `webhook-timestamp` to that epoch second, and carries a `webhook-signature` computed for that timestamp. A repeated request for the same logical attempt sent in a later second has a new timestamp and signature. Receivers deduplicate on `webhook-id` and check each request's own timestamp.

## Inspect attempts

Replace the keyspace, tenant UUID, event UUID, endpoint UUID, and replay generation with the values to inspect. Optionally add `AND attempt_number = 1` to select one cumulative attempt number.

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT * FROM gregor.delivery_attempt
WHERE tenant_id = 00000000-0000-0000-0000-000000000001
  AND event_id = 00000000-0000-0000-0000-000000000010
  AND endpoint_id = 00000000-0000-0000-0000-000000000002 AND replay_count = 0;'
```

Each Avro delivery attempt carries nullable typed failure details. Cassandra stores them as a frozen map of text values in `details`. Success has null details and an empty map. HTTP failures store only `{"type":"HTTP_FAILURE"}`. Transport failures have a null status. Their maps contain the failure type, a fixed message derived locally from the type, and an optional simple exception class name. Gregor omits names longer than 128 characters and retains the failure type. Status and outcome have separate columns. Gregor stores neither the request payload nor the receiver body in the audit. Attempt rows have no TTL.

## Endpoint health projection

Gregor keeps one health record for each tenant and endpoint in the Cassandra table `endpoint_health`. The table is the only authority for health. The `persist-delivery-attempt` consumer owns it. No delivery check reads health. The circuit breaker and [automatic disablement](#automatic-disablement) are derived from it. An endpoint without a record has unknown health.

Each stored attempt row is one signal, identified by event ID, replay count, and attempt number. The signal comes from the stored first write, so a duplicate record with a different result does not change health. `SUCCEEDED` is a success. `RETRYABLE_FAILURE` and `PERMANENT_FAILURE` are failures.

Signals are ordered by `attemptedAt`, event ID text, replay count, and attempt number. Arrival order does not matter. The window covers the 24 hours up to and including the newest `attemptedAt`, not the wall clock. It keeps at most the newest 100 signals. The consecutive counters count only retained signals, so they stop at 100.

| Order | State | First matching rule |
|---:|---|---|
| 1 | `UNHEALTHY` | At least 5 consecutive failures |
| 2 | `HEALTHY` | No retained failure, or at least 3 consecutive successes |
| 3 | `DEGRADED` | Any other case |

State does not change with time alone. Use `newest_attempted_at` to judge how old a record is. `transitioned_at` is the newest retained `attemptedAt` when the state was first stored or last changed. It depends on arrival order and can differ after out-of-order arrival or a rebuild.

`failing_since` is the start of the current failure run. The endpoint health API does not return it. Gregor maintains it even when automatic disablement is off.

- It is null when the newest retained signal is a success.
- If a success is retained and the newest signal is a failure, it is the `attemptedAt` of the first failure after the newest retained success. A late success can move it later.
- If every retained signal is a failure, the stored value carries over while at least one earlier signal stays retained. Dropping signals by count or age does not reset it, so it can be older than every retained signal. A late, older failure that is retained can move it earlier.
- If no earlier signal stays retained, a new run starts at the oldest retained failure.
- A duplicate signal, or a late signal that is not retained, does not change it.

Recent failures are the newest 10 failures among the retained signals. They stay visible after recovery until their signals are dropped. Each contains the event ID, replay count, attempt number, `attemptedAt`, outcome, and optional HTTP status and failure type. The health table stores no payload, receiver body, signing data, receiver URL, event type, exception class, or message text. Records have no TTL.

`attemptedAt` comes from the Gregor worker clock. A future-dated attempt can push valid signals out of the window. Keep clocks synchronized within one second.

The consumer confirms the attempt row, then the health update, then the circuit breaker update, then the lifecycle evaluation if automatic disablement is enabled, then commits the Kafka offset. After a restart, it continues from the stored record and the committed offsets. If a health update cannot be confirmed, the offset stays uncommitted and the record is processed again. Later records on the same partition wait, including their attempt rows. An unconfirmed health update does not by itself hold webhook delivery. The lifecycle check before each delivery still needs readable Cassandra state.

A health record with missing or invalid fields blocks its partition. Invalid includes values that disagree with the stored signals, a `failing_since` that breaks its rules, and signals that break the order, window, limit, or unique identity rules. Gregor does not repair it. Rebuild endpoint health and circuit breakers to recover.

Inspect one record:

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT * FROM gregor.endpoint_health
WHERE tenant_id = 00000000-0000-0000-0000-000000000001
  AND endpoint_id = 00000000-0000-0000-0000-000000000002;'
```

### Endpoint health API

The API reads health records from Cassandra at `LOCAL_QUORUM`. It never changes a record.

Get one record:

```bash
curl http://localhost:8080/api/endpoint-health/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000002
```

```json
{
  "tenantId": "00000000-0000-0000-0000-000000000001",
  "endpointId": "00000000-0000-0000-0000-000000000002",
  "state": "DEGRADED",
  "transitionedAt": "2026-01-01T12:04:00Z",
  "newestAttemptedAt": "2026-01-01T12:04:00Z",
  "consecutiveFailures": 1,
  "consecutiveSuccesses": 0,
  "recentFailures": [
    {
      "eventId": "00000000-0000-0000-0000-000000000005",
      "replayCount": 0,
      "attemptNumber": 1,
      "attemptedAt": "2026-01-01T12:04:00Z",
      "outcome": "RETRYABLE_FAILURE",
      "httpStatus": 503,
      "failureType": "HTTP_FAILURE"
    }
  ]
}
```

`recentFailures` contains at most 10 failures, newest first. It is `[]` when there are none. `httpStatus` and `failureType` are omitted when they are absent. An unknown stored failure type is also omitted.

List records:

```bash
curl 'http://localhost:8080/api/endpoint-health?tenantId=00000000-0000-0000-0000-000000000001&limit=2'
```

```json
{
  "items": [
    {
      "tenantId": "00000000-0000-0000-0000-000000000001",
      "endpointId": "00000000-0000-0000-0000-000000000003",
      "state": "HEALTHY",
      "transitionedAt": "2026-01-01T12:00:00Z",
      "newestAttemptedAt": "2026-01-01T12:10:00Z",
      "consecutiveFailures": 0,
      "consecutiveSuccesses": 11
    },
    {
      "tenantId": "00000000-0000-0000-0000-000000000001",
      "endpointId": "00000000-0000-0000-0000-000000000004",
      "invalid": true
    }
  ],
  "nextCursor": "AAAAAAAAAAcAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAABA"
}
```

An item with `invalid: true` is a record that also blocks the projection. Rebuild endpoint health and circuit breakers to recover.

| Status | Title | Cause |
|---:|---|---|
| `200` | None | The record was found, or the page was read. `items` is `[]` when nothing matches. |
| `400` | `Invalid request` | A path or query parameter is invalid. Gregor does not read storage. |
| `404` | `Endpoint health not found` | The endpoint has no health record. Only the single read returns this status. |
| `503` | `Endpoint health unavailable` | Cassandra could not be read, or the single read found an invalid record. The list returns an invalid record as an `invalid` item instead. |

| Query parameter | Rule |
|---|---|
| `tenantId` | Exact filter. A canonical UUID in either case. Without it, the list covers all tenants. |
| `state` | Exact filter. `HEALTHY`, `DEGRADED`, or `UNHEALTHY`. Case-sensitive. An invalid record matches by its stored state. |
| `limit` | Maximum items per page, `1` through `100`. The default is `50`. |
| `cursor` | The `nextCursor` value of the previous page. |

An empty or repeated known parameter returns `400`. Unknown parameters are ignored.

Follow `nextCursor` until it is absent. Keep the same filters during a traversal. Changed filters can give incomplete results. The order has no meaning. There is no snapshot and no total count. An endpoint that is added or changes state during a traversal may or may not appear. Cursors do not expire and survive a restart.

`state` does not change with time alone. `newestAttemptedAt` shows how old a record is.

The filters use the indexes `endpoint_health_tenant_id_idx` and `endpoint_health_state_idx`. The indexes are additive. The table key and existing rows do not change. If the table already has rows, filtered requests can return `503` until Cassandra finishes building the indexes.

### Endpoint health metric and log

The counter `gregor.endpoint.health.transitions` counts confirmed state transitions:

| Tag | Values |
|---|---|
| `from` | `NONE` for the first record of an endpoint, or `HEALTHY`, `DEGRADED`, `UNHEALTHY` |
| `to` | `HEALTHY`, `DEGRADED`, `UNHEALTHY` |

```bash
curl http://localhost:8080/actuator/metrics/gregor.endpoint.health.transitions
```

The path returns `404` before the first transition since startup.

Each transition also writes one `INFO` line:

```text
Endpoint health transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [from=DEGRADED] [to=UNHEALTHY] [transitionedAt=2026-01-01T12:04:00Z]
```

Metrics and logs are best effort. The API is the authority. An unconfirmed write or a crash can lose a transition. A rebuild records its transitions again.

## Endpoint circuit breaker

Gregor keeps circuit breaker state for each tenant and endpoint in the Cassandra table `endpoint_circuit_breaker`. The table is the only authority for breaker state. The shared delivery path reads it before every HTTP request.

| Property under `gregor.webhook.circuit-breaker` | Valid values |
|---|---|
| `failure-threshold` | `1` through `100` |
| `failure-window` | `1ms` through `24h` |
| `cooldown` | `1ms` through `24h` |
| `half-open-success-threshold` | `1` through `100` |
| `half-open-maximum-probes` | `1` through `100`, and at least `half-open-success-threshold` |

Durations must be whole milliseconds. Invalid configuration fails startup. `half-open-maximum-probes` limits the number of unexpired probe claims per endpoint. A configuration change affects later transitions, claims, and free-slot checks only. It never changes a stored `open_until` or claim expiry. Lowering the limit revokes no claim and can leave no free slot.

### Breaker states

| State | Meaning |
|---|---|
| `CLOSED` | No row, or a stored `CLOSED` row |
| `OPEN` | A stored `OPEN` row before `open_until` |
| `HALF_OPEN` | A stored `OPEN` row at or after `open_until`. This state is derived and never stored. |

The breaker uses the signals retained in `endpoint_health`, in the same order. It does not use the health state. Signals that health no longer retains do not count.

- **Opening:** the breaker opens when the newest unbroken run of failures reaches `failure-threshold`. Only failures within `failure-window` of the newest signal count, including a failure exactly at the limit. After a closing, only signals after `closed_at` count. `opened_at` is the time of the newest failure. `open_until` is `opened_at` plus `cooldown`.
- **Cooldown:** signals before `open_until` are ignored, including successes.
- **Recovery:** signals at or after `open_until` are processed oldest to newest. `half-open-success-threshold` consecutive successes close the breaker, and `closed_at` is the time of the last one. An earlier failure reopens it with a new cooldown from that failure.

Late signals before `open_until`, or not after `closed_at`, never change the breaker. Health and the breaker can differ: health can be `HEALTHY` while the breaker is still `OPEN`.

Transitions use `attemptedAt` and stored breaker times, never the wall clock. Only the derived `HALF_OPEN` state depends on the current time. `attemptedAt` comes from the Gregor worker clock. A future-dated attempt can extend the open period by the clock error.

`PERMANENT_FAILURE` counts as a failure. Event-specific `4xx` responses can therefore open the breaker of an endpoint that accepts other events.

The breaker and [automatic disablement](#automatic-disablement) derive independently from the same health signals. An open breaker does not disable an endpoint, and automatic disablement does not need an open breaker. Failed probes count once toward both. Deferrals count toward neither.

### Delivery enforcement

If lifecycle state permits delivery, Gregor then reads the breaker at `LOCAL_QUORUM`. See [Lifecycle enforcement](#lifecycle-enforcement). The rule is the same for initial deliveries, all three retry topics, and replayed generations. Records with impossible delivery state are discarded without a lifecycle or breaker read.

| State | Delivery |
|---|---|
| `CLOSED` | Normal delivery |
| `OPEN` | No HTTP request. The event is deferred to a retry topic. |
| `HALF_OPEN` | HTTP only with a confirmed probe claim. Otherwise the event is deferred. |

Each breaker deferral uses one clock reading, taken before the lifecycle read, to select its destination. A probe claim takes new readings. The target is `open_until` for an `OPEN` breaker, or the applicable slot expiry for a `HALF_OPEN` breaker. Remaining time is the target minus the clock reading.

| Remaining time | Topic | `nextEligibleAt` |
|---|---|---|
| At least 1 hour | `webhook-events-retry-1h` | Clock reading plus 1 hour |
| At least 10 minutes and below 1 hour | `webhook-events-retry-10m` | Clock reading plus 10 minutes |
| At least 1 minute and below 10 minutes | `webhook-events-retry-1m` | Clock reading plus 1 minute |
| Below 1 minute | `webhook-events-retry-1m` | The target |

`nextEligibleAt` has millisecond precision. For an `OPEN` deferral, it is never after `open_until`. No deferral waits longer than the normal delay of its topic. Other endpoints in that topic wait no longer than they do for normal retries. The destination does not depend on `retryCount` or the consumed topic. Each consumption checks lifecycle state and then the breaker again and can defer the event again.

- **Retry budget:** a deferral changes only `nextEligibleAt`. It uses no retry budget, creates no attempt row or health signal, and never publishes a dead letter. The next real attempt keeps its attempt number, and a later retry selects its topic from the unchanged `retryCount`.
- **Initial events:** a deferred initial event moves to a retry topic with `retryCount` unchanged. A later dead letter can have a non-null `nextEligibleAt` with `retryCount` 0.
- **No deferral limit:** an event is deferred for as long as each check finds the breaker `OPEN`, or `HALF_OPEN` without a usable claim. Each republication gets a new Kafka timestamp, so topic retention does not end a deferral chain.
- **Opening lag:** the breaker opens asynchronously. Requests already in progress, and requests sent before earlier attempts are persisted, still reach the endpoint.
- **Permanent failures:** `PERMANENT_FAILURE` counts toward opening. Event-specific `4xx` responses can defer valid events of the same endpoint.

If lifecycle state permits delivery and the first breaker read fails, Gregor delivers the event as if the breaker is `CLOSED` and writes one `WARN` line. This applies to a Cassandra failure, an invalid row, and a non-UUID tenant or endpoint ID. For a non-UUID tenant or endpoint ID, Gregor reads neither lifecycle state nor the breaker. Gregor does not retry the read.

A Cassandra outage normally fails the lifecycle check first, which pauses delivery. If only the first breaker read fails, the event is delivered. If a claim cannot be confirmed because of a failed read or repeated unknown writes, the event is deferred. After the store is initialized, the lifecycle read and the first breaker read each take at most one driver request timeout. Before the first successful initialization, the lifecycle read can add up several driver timeouts. A claim adds at most 10 reads and 10 writes. Each is bounded by the driver request timeout (`spring.cassandra.request.timeout`, `2s` by default). The lifecycle read, the first breaker read, and the claim together take at most about 44 seconds at the default. This fits within the five minutes that Gregor reserves between the maximum eligibility wait and the Kafka poll interval.

An interruption during the lifecycle read or the first breaker read fails processing. It restores the interrupt flag, makes no HTTP request, publishes nothing, and leaves the offset uncommitted.

### Half-open probes

A `HALF_OPEN` endpoint receives only requests that hold a probe claim, apart from the exceptions below. A claim occupies one slot until it expires. `half-open-maximum-probes` is the number of slots per endpoint.

- **Hold:** the hold is the longer of `cooldown` and `response-timeout + 5s`. The claim expiry is the clock reading of the claim plus the hold, truncated to milliseconds.
- **Slot release:** a slot is free at its exact expiry. A result never frees it early. Claims survive reopening, closing, and restart, and count against the limit in any later `HALF_OPEN` period.
- **Selection:** initial, retry, and replayed events are equal. The first valid event that wins a slot is the probe. A probe is an ordinary attempt and uses retry budget.

An event that cannot probe is deferred. The target depends on the reason:

| Reason | Target |
|---|---|
| No free slot, with `n` unexpired claims | Expiry number `n - limit + 1`, sorted earliest first |
| An unexpired claim for the same logical attempt, even with a free slot | The expiry of the existing claim |
| A confirmed claim with less than `response-timeout + 1s` left | Its own expiry, even if that has passed |

A claim uses at most 10 cycles. Each cycle reads the breaker again. A cycle that finds the breaker `CLOSED` or absent delivers the event without a claim. A cycle that finds it `OPEN` defers the event until `open_until`. A failed read or 10 undecided cycles leaves the claim unconfirmed. An unconfirmed claim makes no HTTP request, writes one `WARN` line, and defers the event to `webhook-events-retry-1m` for one minute.

An early closing does not release deferred events early. They wait for their stored `nextEligibleAt`.

An interruption during the claim restores the interrupt flag, fails processing, makes no HTTP request, publishes nothing, and leaves the offset uncommitted. A stored claim keeps its slot until it expires. An interruption after the last check can still reach HTTP. It is then handled as a request failure.

**Exceptions to the limit:** these requests are not bounded by the limit:

- Requests sent as `CLOSED` after a failed first breaker read. They can also close or reopen the breaker.
- Requests sent when the clock error between workers is larger than the margin in the hold.
- Requests sent after a long pause between the claim check and HTTP.

**Lost probe capacity:** a crash after claiming can waste a slot until it expires. If an attempt row already exists for the logical attempt, a repeated probe adds no health signal, and the breaker waits for another probe.

### Breaker storage and failure behavior

The table key is `((tenant_id, endpoint_id))`. Rows have a revision and no TTL. The first opening creates the row. An evaluation without a transition writes nothing. An existing endpoint is evaluated when its next attempt record is processed.

`probe_claims` is a list of probe claims. Each claim stores `event_id`, `replay_count`, `attempt_number`, `claim_token`, and `expires_at`. `event_id` is text, exactly as received. An empty or null list means no claims. Claims and breaker state share the row revision.

Delivery workers also write the row, but only to add a claim. A claim write changes only the claims and the revision, and removes expired claims. It applies only if the row still has the revision that was read. A transition keeps all claims.

Any `persist-delivery-attempt` consumer instance can write transitions. Each cycle reads the breaker and then the health record at `LOCAL_SERIAL`. A write applies only if the row is still absent or still has the revision that was read. A lost or unknown write result starts a new cycle, for at most 10 cycles. An interrupted thread starts no further cycle.

Every processed attempt record evaluates the breaker, including a duplicate. Redelivery after a crash between the health and breaker writes completes the missing update. After a restart, evaluation continues from the stored row, and a stored cooldown keeps its deadline.

If a breaker update cannot be confirmed, the offset stays uncommitted and the record is processed again. Later records on the same partition wait. An unconfirmed breaker update does not by itself hold webhook delivery. The lifecycle check before each delivery still needs readable Cassandra state. A missing or invalid health record also makes the update unconfirmed.

A breaker row with an unknown state, a stored `HALF_OPEN`, a revision below 1, a missing required timestamp, or invalid claim data blocks its `persist-delivery-attempt` partition. The first breaker read of a webhook delivery treats the row as `CLOSED`. An invalid row read during a claim makes the claim unconfirmed. `OPEN` requires `opened_at` and a later `open_until`. `CLOSED` requires `closed_at`. Gregor does not change or repair an invalid row. Rebuild endpoint health and circuit breakers to recover.

Claim data is invalid in these cases:

- A claim has a null field.
- `replay_count` is below 0, or `attempt_number` is below 1.
- Two claims have the same `claim_token`.
- Two claims have the same `event_id`, `replay_count`, and `attempt_number`.

A blank `event_id`, an expired claim, and claims on a `CLOSED` row are valid.

Inspect one row:

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT * FROM gregor.endpoint_circuit_breaker
WHERE tenant_id = 00000000-0000-0000-0000-000000000001
  AND endpoint_id = 00000000-0000-0000-0000-000000000002;'
```

### Circuit breaker metric and log

The counter `gregor.endpoint.circuit.breaker.transitions` counts confirmed transitions:

| `from` | `to` |
|---|---|
| `CLOSED` | `OPEN` |
| `HALF_OPEN` | `OPEN` |
| `HALF_OPEN` | `CLOSED` |

```bash
curl http://localhost:8080/actuator/metrics/gregor.endpoint.circuit.breaker.transitions
```

The path returns `404` before the first transition since startup. One confirmed write records one transition, from the effective state at the signal times to the stored result.

Each transition also writes one `INFO` line:

```text
Endpoint circuit breaker transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [from=CLOSED] [to=OPEN]
```

Metrics and logs are best effort. The table is the authority. An unconfirmed write or a crash can lose a transition. A rebuild records its transitions again.

### Deferral metric and log

The counter `gregor.webhook.delivery.deferrals` counts deferrals acknowledged by Kafka. Its only tags are `topic`, the destination topic, and `reason`:

| `reason` | Meaning |
|---|---|
| `CIRCUIT_BREAKER` | Any breaker or probe deferral, including an unconfirmed probe claim |
| `ENDPOINT_DISABLED` | The endpoint is disabled |
| `LIFECYCLE_UNCONFIRMED` | Lifecycle state could not be read, or its current row is invalid |

```bash
curl http://localhost:8080/actuator/metrics/gregor.webhook.delivery.deferrals
```

The path returns `404` before the first deferral since startup. Each acknowledged deferral also writes one `INFO` line:

```text
Webhook delivery deferred [eventId=00000000-0000-0000-0000-000000000010] [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [retryCount=0] [replayCount=0] [topic=webhook-events-retry-1m] [reason=CIRCUIT_BREAKER] [nextEligibleAt=2026-01-01T12:01:04Z]
```

Each delivery check with unconfirmed lifecycle state writes one `WARN` line, before the deferral is published:

```text
Endpoint lifecycle state is not confirmed, deferring delivery [eventId=00000000-0000-0000-0000-000000000010] [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002]
```

The counter and log lines are best effort. A failure to record does not fail or repeat delivery processing.

### Probe metric and log

The counter `gregor.endpoint.circuit.breaker.probes` counts confirmed probe claims. It has no tags. A confirmed claim counts even if too little hold remains to send.

```bash
curl http://localhost:8080/actuator/metrics/gregor.endpoint.circuit.breaker.probes
```

The path returns `404` before the first confirmed claim since startup. Each confirmed claim also writes one `INFO` line:

```text
Endpoint circuit breaker probe claimed [eventId=00000000-0000-0000-0000-000000000010] [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [replayCount=0] [attemptNumber=1]
```

Each unconfirmed claim writes one `WARN` line:

```text
Endpoint circuit breaker probe claim is not confirmed, deferring delivery [eventId=00000000-0000-0000-0000-000000000010] [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [replayCount=0] [attemptNumber=1]
```

The counter and log lines are best effort. A failure to record does not fail or repeat delivery processing. A claim records no breaker transition. Logs never contain the claim token.

### Rebuild endpoint health and circuit breakers

A rebuild deletes the health and circuit breaker state of every endpoint and recreates both from the attempts still in the `persist-delivery-attempt` topic. **Health and breaker state that depend on attempts older than the topic retention are lost.** Attempt rows stay and remain the source of each signal. A rebuild also projects retained attempts that were consumed without a health update. It clears probe claims together with breaker state and does not recreate them. It does not delete or rewrite lifecycle state or audit entries.

A rebuild recreates `failing_since` from the retained topic records, so a run that started before the oldest retained record gets a later start. When automatic disablement is enabled, each processed record is also evaluated. The 1-hour limit on the newest signal prevents transitions from old attempts. Recent attempts can still cause a transition.

Rebuilt breaker state can differ from the earlier state, because late arrival and configuration changes affect which transitions occurred. A rebuild can store an `OPEN` breaker whose `open_until` is already in the past.

1. Stop Gregor.
2. Wait until the consumer group state is `Empty`:

    ```bash
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --state --group persist-delivery-attempt
    ```

3. Clear the health and circuit breaker tables together. Replace `gregor` if `CASSANDRA_KEYSPACE` is set:

    ```bash
    docker compose exec -T cassandra cqlsh -e 'TRUNCATE gregor.endpoint_health; TRUNCATE gregor.endpoint_circuit_breaker;'
    ```

4. Reset the group to the earliest offsets:

    ```bash
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --group persist-delivery-attempt --topic persist-delivery-attempt --reset-offsets --to-earliest --execute
    ```

5. Start Gregor.

## Endpoint lifecycle

Gregor keeps a lifecycle state for each tenant and endpoint in the Cassandra table `endpoint_lifecycle_transition`. Operators can inspect an endpoint, disable it, and re-enable it over HTTP. If [automatic disablement](#automatic-disablement) is enabled, Gregor also disables failing endpoints and confirms their recovery.

**Disabling an endpoint stops new deliveries to it.** Its events wait in Kafka and are released automatically after re-enabling. See [Lifecycle enforcement](#lifecycle-enforcement).

| State | Meaning |
|---|---|
| `ENABLED` | The endpoint is enabled. An endpoint without a record is `ENABLED` at revision 0. |
| `MANUALLY_DISABLED` | An operator disabled the endpoint. |
| `AUTOMATICALLY_DISABLED` | Gregor disabled the endpoint after sustained failure. Only an operator command changes this state. |
| `RECOVERING` | An operator re-enabled an automatically disabled endpoint, and its recovery is not yet confirmed. Delivery is permitted. |

| Command | Current state | Result |
|---|---|---|
| Disable | `ENABLED`, `AUTOMATICALLY_DISABLED`, `RECOVERING` | `MANUALLY_DISABLED` |
| Disable | `MANUALLY_DISABLED` | Unchanged |
| Re-enable | `MANUALLY_DISABLED`, `RECOVERING` | `ENABLED` |
| Re-enable | `AUTOMATICALLY_DISABLED` | `RECOVERING` |
| Re-enable | `ENABLED` | Unchanged |

### Automatic disablement

Automatic disablement is off by default.

| Property under `gregor.webhook.automatic-disablement` | Environment override | Valid values | Default |
|---|---|---|---|
| `enabled` | `WEBHOOK_AUTOMATIC_DISABLEMENT_ENABLED` | Spring Boot boolean forms | `false` |
| `failure-threshold` | `WEBHOOK_AUTOMATIC_DISABLEMENT_FAILURE_THRESHOLD` | `1` through `100` | `20` |
| `failure-period` | `WEBHOOK_AUTOMATIC_DISABLEMENT_FAILURE_PERIOD` | `1ms` through `30d`, whole milliseconds | `24h` |

An invalid value fails startup, even when `enabled` is `false`. When `enabled` is `true`, startup also fails if `failure-threshold` is below `gregor.webhook.circuit-breaker.failure-threshold`.

When `enabled` is `false`, Gregor makes no automatic transition. Stored disablements stay enforced, and `RECOVERING` stays until an operator command changes it. `gregor.webhook.lifecycle.writes-enabled` controls operator commands only and does not affect automatic transitions.

After each processed attempt record, Gregor evaluates the endpoint of that record. The cutoff is the time of the latest lifecycle transition. An endpoint without a transition has no cutoff.

| Current state | New state | Conditions |
|---|---|---|
| `ENABLED`, `RECOVERING` | `AUTOMATICALLY_DISABLED` | The newest unbroken run of retained failures has at least `failure-threshold` failures after the cutoff. The time from the period start to the newest signal is at least `failure-period`. The newest signal is fresh. |
| `RECOVERING` | `ENABLED` | The 3 newest retained signals are successes after the cutoff. The newest signal is fresh. |

- The period start is the later of `failing_since` and the cutoff.
- A signal is fresh when it is at most 1 hour older than the worker clock. A signal ahead of the worker clock is fresh.
- A signal exactly at the cutoff does not count. Failures at or before a re-enable never count toward a later disablement.
- `MANUALLY_DISABLED` and `AUTOMATICALLY_DISABLED` never change automatically.

**Audit:** an automatic transition is an ordinary audit entry with actor type `SYSTEM` and actor `gregor`. An operator can also submit `gregor` as the actor, but that entry has actor type `OPERATOR`. The reason has one of these forms:

```text
Sustained failure: 20 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z.
Recovery confirmed: 3 consecutive successes
```

The failure count stops at 100, because health retains at most 100 signals.

**Recovery path:**

1. Correct the cause of the failures.
2. Inspect the endpoint and read its `revision`.
3. Send a re-enable command with that revision to an instance with lifecycle writes enabled. The state becomes `RECOVERING`, and delivery resumes.
4. Three consecutive successes move the endpoint to `ENABLED`. A second re-enable command also moves it to `ENABLED`. A new sustained failure disables it again after a full `failure-period`.

There is no timed re-enabling, and Gregor sends no probes to a disabled endpoint. Automatic transitions and re-enabling do not change the circuit breaker or its probe claims.

**Coordination:** each evaluation uses at most 10 cycles. Each cycle reads lifecycle state and then the health record at `LOCAL_SERIAL`. A write applies only if its revision does not exist yet. A rejected or unknown write starts a new cycle, which decides again from the current state. Gregor recognizes its own transition by its ID and does not apply it twice. If an operator command and an automatic transition compete for the same revision, only one is stored. A command that loses returns `409`.

If an evaluation cannot be confirmed, the offset stays uncommitted and the record is processed again. This happens after a failed or invalid lifecycle or health read, a missing row for the attempted revision when a later revision exists, a missing health record, 10 undecided cycles, an interruption, or a needed transition at revision `9223372036854775807`. An applied transition is counted and logged at most once. If its evaluation ends unconfirmed, the transition and its audit entry stay stored, but it is not counted or logged.

**Risks and limits:**

- Event-specific `4xx` responses can disable an endpoint when no other event succeeds.
- A network outage on the Gregor side can disable every endpoint with traffic.
- Low traffic or a long breaker cooldown can keep an endpoint below the failure count.
- Clock error between hosts shifts the cutoff and the freshness limit.
- Consumer lag above 1 hour delays a transition until a fresh attempt is processed.
- An unconfirmed evaluation, such as one caused by an invalid lifecycle row, blocks later attempt records on its partition, including those of other endpoints.
- While the feature is enabled, each attempt record adds Cassandra reads.

### Lifecycle enforcement

**A Cassandra outage pauses delivery for every endpoint.** Gregor sends no HTTP request while it cannot confirm lifecycle state. The pause uses no retry budget, and delivery resumes without operator action. **An invalid current lifecycle row blocks its endpoint until the row is repaired.** Gregor does not repair it. Repair is manual.

Gregor reads lifecycle state once for each delivery, before the circuit breaker. The rule is the same for initial events, all three retry topics, and replayed generations.

| Lifecycle state | Result |
|---|---|
| No record, `ENABLED`, `RECOVERING` | Continue to the circuit breaker check |
| `MANUALLY_DISABLED`, `AUTOMATICALLY_DISABLED` | No HTTP request. The event is deferred with reason `ENDPOINT_DISABLED`. |
| Failed read or invalid current row | No HTTP request. The event is deferred with reason `LIFECYCLE_UNCONFIRMED`. |
| Not read, because the tenant or endpoint ID is not a UUID | Continue to the circuit breaker check |

| Reason | Topic | `nextEligibleAt` |
|---|---|---|
| `ENDPOINT_DISABLED` | `webhook-events-retry-10m` | Clock reading plus 10 minutes |
| `LIFECYCLE_UNCONFIRMED` | `webhook-events-retry-1m` | Clock reading plus 1 minute |

The clock is read before the lifecycle read. Both intervals are fixed. A lifecycle deferral changes only `nextEligibleAt`. It uses no retry budget and creates no attempt row, health signal, breaker change, probe claim, or dead letter. The number and age of deferrals have no limit. Events of a disabled endpoint circulate until it is re-enabled.

**Guarantee:** while the endpoint remains disabled, a delivery whose lifecycle check starts after a disable command was confirmed with `200` sends no HTTP request. A command that returns `503` gives no guarantee. Inspect the endpoint. While the endpoint remains disabled, the guarantee then applies to checks that start after inspection confirms the disabled state.

The same guarantee applies to deliveries whose lifecycle check starts after Gregor confirms an automatic disablement.

**Remaining window:** there is no second check before HTTP. A delivery that passed the check before the disablement can still read the breaker, claim a probe, and send its request. The breaker read and the claim can take about 42 seconds at the default Cassandra request timeout. A long process pause can extend the window. The result is processed normally: it is audited, uses retry budget, and updates health and the breaker. A retry that it schedules is deferred if the endpoint is still disabled when the retry is consumed.

**Release after re-enabling:**

- An event deferred with `ENDPOINT_DISABLED` becomes eligible at most 10 minutes after re-enabling.
- An event waiting for another reason keeps its own `nextEligibleAt`, up to 1 hour.
- Consumer backlog and circuit breaker deferrals add to both times.
- Re-enabling does not change the circuit breaker. Released events follow the normal breaker and probe rules.
- No release order or release rate is promised.

Ingest and replay still return `202` for a disabled endpoint. A replayed event is deferred with its generation, command ID, and counters unchanged.

### Lifecycle write setting

The property `gregor.webhook.lifecycle.writes-enabled` controls both commands. Its environment override is `WEBHOOK_LIFECYCLE_WRITES_ENABLED`, and its default is `false`. It accepts Spring Boot's boolean forms: `true`, `on`, `yes`, and `1`, or `false`, `off`, `no`, and `0`. Any other value, including an empty one, fails startup.

When it is `false`, a valid command returns `403` without storage access. Inspect stays available. Start Gregor with lifecycle writes enabled:

```bash
WEBHOOK_LIFECYCLE_WRITES_ENABLED=true bash ./gradlew bootRun
```

Delivery enforcement ignores this setting. Endpoints already stored as disabled are blocked. With writes off, re-enabling returns `403` until Gregor is restarted with writes on. This also applies to automatically disabled endpoints. Automatic transitions ignore this setting.

### Endpoint lifecycle API

Tenant and endpoint IDs are canonical UUIDs in either case. Gregor does not check that an endpoint is configured or known.

Inspect one endpoint:

```bash
curl http://localhost:8080/api/endpoint-lifecycle/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000002
```

An endpoint without lifecycle or health records returns:

```json
{
  "tenantId": "00000000-0000-0000-0000-000000000001",
  "endpointId": "00000000-0000-0000-0000-000000000002",
  "state": "ENABLED",
  "revision": 0,
  "recentFailuresStatus": "NO_RECORD",
  "recentFailures": []
}
```

`latestTransition` is present when the revision is at least 1. `recentFailures` is always present. It contains at most 10 failures, newest first, with the same fields as the [endpoint health API](#endpoint-health-api).

| `recentFailuresStatus` | Health record | `recentFailures` |
|---|---|---|
| `AVAILABLE` | Valid | The retained failures, or `[]` when there are none |
| `NO_RECORD` | Absent | `[]` |
| `UNAVAILABLE` | Invalid or unreadable | `[]` |

The health record never changes the status code or the lifecycle fields.

Disable an endpoint:

```bash
curl --include \
    --request POST \
    --header 'Content-Type: application/json' \
    --data '{"expectedRevision":0,"actor":"alice","reason":"Receiver maintenance"}' \
    http://localhost:8080/api/endpoint-lifecycle/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000002/disable
```

```json
{
  "tenantId": "00000000-0000-0000-0000-000000000001",
  "endpointId": "00000000-0000-0000-0000-000000000002",
  "state": "MANUALLY_DISABLED",
  "revision": 1,
  "latestTransition": {
    "transitionId": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
    "fromState": "ENABLED",
    "actor": "alice",
    "actorType": "OPERATOR",
    "reason": "Receiver maintenance",
    "transitionedAt": "2026-01-01T12:00:00Z"
  }
}
```

Re-enable it:

```bash
curl --include \
    --request POST \
    --header 'Content-Type: application/json' \
    --data '{"expectedRevision":1,"actor":"bob","reason":"Maintenance finished"}' \
    http://localhost:8080/api/endpoint-lifecycle/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000002/re-enable
```

```json
{
  "tenantId": "00000000-0000-0000-0000-000000000001",
  "endpointId": "00000000-0000-0000-0000-000000000002",
  "state": "ENABLED",
  "revision": 2,
  "latestTransition": {
    "transitionId": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
    "fromState": "MANUALLY_DISABLED",
    "actor": "bob",
    "actorType": "OPERATOR",
    "reason": "Maintenance finished",
    "transitionedAt": "2026-01-01T12:30:00Z"
  }
}
```

A command body is a JSON object with exactly these fields:

| Field | Rule |
|---|---|
| `expectedRevision` | An integer from `0` through `9223372036854775807` |
| `actor` | 1 to 128 printable ASCII characters, not blank |
| `reason` | 1 to 512 Unicode code points, not blank, no control characters or unpaired surrogates |

Gregor stores and returns `actor` and `reason` without trimming. Unknown fields, duplicate fields, trailing content, and invalid UTF-8 are rejected.

The body is always read as UTF-8. A `charset` parameter such as `UTF-16` is ignored when the content type can be parsed. A content type with an unsupported charset or a malformed parameter cannot be parsed and returns `415` with a non-empty body. An empty body returns `400` whatever the content type.

A changed state and an unchanged result both need an `expectedRevision` that matches the current revision. An unchanged result returns the stored state. It adds no revision, audit entry, log line, or metric count, and keeps the earlier actor and reason.

| Status | Title | Detail |
|---|---|---|
| `400 Bad Request` | Invalid request | The path or request body is invalid. |
| `403 Forbidden` | Lifecycle writes disabled | Endpoint lifecycle writes are disabled. |
| `409 Conflict` | Revision conflict | The expected revision is not the current revision. |
| `415 Unsupported Media Type` | Unsupported media type | The request body must be application/json. |
| `503 Service Unavailable` | Endpoint lifecycle unavailable | Endpoint lifecycle state could not be read or confirmed. |

A command whose `Accept` header does not allow `application/json` returns the framework's `406` response and stores nothing. A state change at revision `9223372036854775807` returns `503` and stores nothing.

### Unconfirmed lifecycle commands

A command uses at most 10 cycles. Each cycle reads the current state again. A write with a rejected or unknown result starts a new cycle. A failed read ends the command with `503`. A command runs at most 20 Cassandra statements. This takes about 40 seconds at the default `spring.cassandra.request.timeout` of `2s` once storage is initialized.

Gregor recognizes its own transition by its ID and does not apply it twice. If another transition supersedes it first, the response still shows the state and revision that this command produced.

A `503` can leave an applied transition with its audit entry. A repeated command after a lost success response returns `409`. After a `409` or `503`, inspect the endpoint before sending another command.

### Lifecycle storage and audit history

The table key is `((tenant_id, endpoint_id), revision)`. One row is both the state and the audit entry. The row at the highest revision is the current state. Rows have no TTL and are never updated or deleted. The first transition has revision 1, and each later transition adds 1. Revisions give the order. Timestamps can go backwards between hosts.

Lifecycle commands, automatic evaluation, and inspection read at `LOCAL_SERIAL`. The delivery check reads the row at the highest revision at `LOCAL_QUORUM`. Transitions commit at `LOCAL_QUORUM`, so the delivery check observes every transition confirmed before it starts. A row with an unknown state or actor type, a revision below 1, or missing data is invalid. For an invalid record, commands and inspection return `503`. An invalid current row also blocks delivery to its endpoint. When automatic disablement is enabled, it also blocks the `persist-delivery-attempt` partition of the endpoint. Gregor does not repair it.

Read the full audit history of one endpoint:

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT * FROM gregor.endpoint_lifecycle_transition
WHERE tenant_id = 00000000-0000-0000-0000-000000000001
  AND endpoint_id = 00000000-0000-0000-0000-000000000002
ORDER BY revision ASC;'
```

### Lifecycle metric and log

The counter `gregor.endpoint.lifecycle.transitions` counts confirmed operator and automatic transitions. Its only tags are `from` and `to`, the lifecycle states before and after the transition.

```bash
curl http://localhost:8080/actuator/metrics/gregor.endpoint.lifecycle.transitions
```

The path returns `404` before the first transition since startup. Each confirmed transition also writes one `INFO` line:

```text
Endpoint lifecycle transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [from=ENABLED] [to=MANUALLY_DISABLED] [revision=1] [transitionedAt=2026-01-01T12:00:00Z]
```

Metrics and logs are best effort. The table is the authority. Logs and metric tags never contain the actor or reason.

## Kafka and schema registry

The bundled Kafka budget is 1,049,600 bytes, including the endpoint key and Confluent and Kafka framing. Gregor rejects a producer request limit below this budget at startup. `CAMEL_COMPONENT_KAFKA_MAX_REQUEST_SIZE` can raise the producer limit but does not raise the replay budget. Keep broker `message.max.bytes` and any webhook topic `max.message.bytes` override at or above the bundled budget. The producer defaults to `acks=all`. Gregor rejects an effective `acks=0` setting, including through Kafka additional properties.

The registry stores its schemas in the one-partition, compacted `_schemas` topic on the Kafka volume. Gregor publishes Confluent Avro values with magic byte `0`, a numeric writer schema ID, and binary datum bytes, using `<topic>-value` subjects. Decoding uses the exact writer ID and any pinned reference versions, not the latest schema. Keep those schema IDs and versions available for as long as records, stored occurrences, or pending replay commands need decoding. Gregor adds only its generated `WebhookEvent`, `DeliveryAttempt`, `DeliveryOutcome`, `DeliveryFailureDetails`, and `DeliveryFailureType` classes to Avro's default trust policy.

```bash
curl -fsS http://localhost:${SCHEMA_REGISTRY_PORT:-8081}/subjects
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic _schemas
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group webhook-events-dead-letter
```

Gregor uses these retention settings when creating topics. Changing `KAFKA_RETRY_TOPIC_RETENTION` or `KAFKA_DEAD_LETTER_TOPIC_RETENTION` does not change `retention.ms` on existing topics. The dead-letter override still applies to deadlines for newly stored Cassandra occurrences.

| Topic | Retention at creation | Producer | Consumer group |
|---|---|---|---|
| `webhook-events` | 7 days | `POST /api/events` and replay relay | Source delivery (`webhook-events`) |
| `persist-delivery-attempt` | 30 days | Delivery result route | Cassandra persistence, endpoint health, circuit breaker, and automatic disablement (`persist-delivery-attempt`) |
| `webhook-events-retry-1m` | Configured retry retention (`7d` by default) | Delivery result route and breaker or unconfirmed lifecycle deferral | Time-gated 1-minute tier (`webhook-events-retry-1m`) |
| `webhook-events-retry-10m` | Configured retry retention (`7d` by default) | Delivery result route and breaker or disabled-endpoint deferral | Time-gated 10-minute tier (`webhook-events-retry-10m`) |
| `webhook-events-retry-1h` | Configured retry retention (`7d` by default) | Delivery result route and breaker deferral | Time-gated 1-hour tier (`webhook-events-retry-1h`) |
| `webhook-events-dead-letter` | Configured dead-letter retention (`30d` by default) | Delivery result route | Cassandra persistence (`webhook-events-dead-letter`) |

All six application topics use `endpointId` keys, 12 default partitions, and replication factor 1. All values preserve the tenant, event, and endpoint identities.

## Dead-letter occurrence storage

The table's primary key is `((bucket), row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count)`. A canonical row (kind `0`) uses the event-derived bucket, event UUID, tenant UUID, endpoint UUID, and generation. Its locator (kind `1`) uses the same bucket, the distinct occurrence UUID, two zero UUIDs, and generation `-1`. It targets the full delivery key and generation. One conditional write creates the pair with the same TTL.

The canonical occurrence stores the Kafka record's metadata timestamp at millisecond precision, writer schema ID, original datum bytes without the Confluent prefix, cumulative attempt count, counter-validity flag, maximum datum size across the next generation's event envelopes and attempt records, and exact deadline. The deadline is the Kafka timestamp plus the retention configured at first storage. Gregor stores no schema JSON, Kafka headers, or signing material in the occurrence and makes no HTTP call when consuming a dead letter.

A replay command (kind `2`) uses the locator's address apart from the row kind. Its existence records acceptance. Admission atomically checks the exact canonical row and locator and inserts a TTL-free command without rewriting or extending those source cells. The pending payload lives independently of the source. After acknowledgement and Cassandra confirmation, the command retains metadata and publication time, but not the schema ID or datum bytes.

Each persistence group commits its own offset only after a confirmed Cassandra write or confirmation of its existing first write. The attempt consumer also requires a confirmed endpoint health update, a confirmed circuit breaker update, and, when automatic disablement is enabled, a confirmed lifecycle evaluation. A valid dead letter at or past its deadline can commit without a write. Redelivery or a retention configuration change does not rewrite an existing row or its deadline or refresh its TTL. After physical expiry a distinct publication with a newer, still-retained timestamp can establish a new first write. At the same retention setting the original expired publication still skips the write.

On reconnect or resume, each persistence consumer retries the pending record before later records on the partition. A process restart uses broker commits or the earliest retained offset if the commit is missing or out of range. A persistently invalid record blocks its partition while retained. Gregor does not skip or quarantine failed records.

The application excludes occurrences at and after the exact deadline. The latest retained lookup selects the highest retained generation for the full tenant, event, and endpoint key, regardless of timestamps or replay acceptance. Cassandra TTL expires the canonical and locator rows independently of Gregor. Raw CQL visibility can outlast the exact application deadline, and compaction can lag. Kafka retention independently expires log segments. Keep Gregor, the Kafka broker, and Cassandra clocks synchronized within one second. For append-time topics, the broker clock sets the timestamp used to calculate the occurrence deadline.

Use raw CQL to find the bucket and inspect the occurrence ID and exact deadline. Replace the sample bucket, delivery key, and replay generation to inspect one canonical row.

```bash
docker compose exec -T cassandra cqlsh -e 'SELECT bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count, occurrence_id FROM gregor.dead_letter_occurrence LIMIT 10;'
docker compose exec -T cassandra cqlsh -e 'SELECT occurrence_id, delivery_attempt_count, dead_lettered_at, expires_epoch_second, expires_nano, TTL(writer_schema_id)
FROM gregor.dead_letter_occurrence WHERE bucket = 0 AND row_kind = 0
  AND row_id = 00000000-0000-0000-0000-000000000010
  AND key_tenant_id = 00000000-0000-0000-0000-000000000001
  AND key_endpoint_id = 00000000-0000-0000-0000-000000000002 AND replay_count = 0;'
```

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
bash ./gradlew test --tests 'gregor.avro.*' --tests 'gregor.component.*' --tests 'gregor.config.*' --tests 'gregor.controller.*' --tests 'gregor.dto.*' --tests 'gregor.entity.*' --tests 'gregor.repository.*' --tests 'gregor.route.*' --tests 'gregor.service.*'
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

The application listens on port `8080` by default. Ingest, replay, and the mock receiver are reachable without application authentication or authorization. Replay performs no tenant resolution. The endpoint health API is unauthenticated, covers all tenants, and is for trusted local use only. The endpoint lifecycle API is also unauthenticated, covers all tenants, and is for trusted local use only. `/actuator/metrics` exposes standard JVM and HTTP metrics without authentication on the application port. All other actuator endpoints are unavailable. Use Gregor only for trusted local development. Do not expose it or the local Kafka, Registry, Cassandra, and management services to untrusted networks. The bundled signing secret is not for production.

`WEBHOOK_LIFECYCLE_WRITES_ENABLED` is a safety switch for operator commands, not authentication. It does not stop automatic disablement, which `WEBHOOK_AUTOMATIC_DISABLEMENT_ENABLED` controls. Gregor listens on all interfaces unless configured otherwise. The lifecycle `actor` is an unverified claim. Do not put secrets in `actor` or `reason`, because Gregor stores and returns both as given.

Restrict access to the Kafka and Cassandra payload stores to trusted local operators. Keep exchange body and message history body logging off. Do not trace payloads, raw registry responses, bound CQL values, or database and Kafka protocol traffic.
