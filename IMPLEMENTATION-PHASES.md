# Webhook Delivery Service: Build Phases

This document is the complete implementation roadmap for the webhook delivery service. Phase 1, Phases 2A through 2J, and Phases 3A through 3H are implemented and are kept
whole. Every remaining phase is broken into the smallest dependency-ordered increment that still has a useful, independently testable
boundary and its own completion gate. Phase 6 stays one release unit because splitting it would advertise an ordering guarantee that does
not hold yet. Completing groundwork or an isolated test suite does not mark an increment as implemented.

## Status and execution order

| Work                | Status                             | Depends on                                                          |
|---------------------|------------------------------------|---------------------------------------------------------------------|
| Phase 1             | Implemented with known limitations | —                                                                   |
| Phase 2A            | Implemented                        | Phase 1                                                             |
| Phase 2B            | Implemented                        | Phase 2A                                                            |
| Phase 2C            | Implemented                        | Phase 2B                                                            |
| Phase 2D            | Implemented                        | Phase 2C                                                            |
| Phase 2E            | Implemented                        | Phase 2D                                                            |
| Phase 2F            | Implemented                        | Phase 2E                                                            |
| Phase 2G            | Implemented                        | Phase 2F                                                            |
| Phase 2H            | Implemented                        | Phase 2G                                                            |
| Phase 2I            | Implemented                        | Phase 2H                                                            |
| Phase 2J            | Implemented                        | Phase 2I                                                            |
| Phase 3A            | Implemented                        | Phase 2                                                             |
| Phase 3B            | Implemented                        | Phase 3A                                                            |
| Phase 3C            | Implemented                        | Phase 3B                                                            |
| Phase 3D            | Implemented                        | Phase 3C                                                            |
| Phase 3E            | Implemented                        | Phase 3D                                                            |
| Phase 3F            | Implemented                        | Phase 3E                                                            |
| Phase 3G            | Implemented                        | Phase 3F                                                            |
| Phase 3H            | Implemented                        | Phase 3G                                                            |
| Phase 3I through 3J | Planned                            | Phase 3H; subphases in listed order                                 |
| Phase 4A through 4B | Planned                            | Stable Phase 2 event contract; can proceed in parallel with Phase 3 |
| Phase 5A through 5R | Planned                            | Phases 2 through 4; subphases in listed order                       |
| Phase 6             | Planned as one release unit        | Phases 2, 3, and 5                                                  |

## Label mapping from the previous roadmap

## Completion rules for every planned increment

- Keep the application runnable and its behavior coherent after the increment. Ship infrastructure ahead of behavior only when the
  increment states exactly which paths stay inactive and proves the active paths unchanged.
- Preserve at-least-once Kafka-to-HTTP behavior and document every new duplicate-delivery window.
- Add unit tests for domain decisions and integration tests for Kafka, Confluent Schema Registry, Cassandra, HTTP, restart, and failure boundaries affected by the
  increment.
- Require Kafka acknowledgement before reporting publication success or committing a source offset. Distinguish durable replay acceptance
  from Kafka publication.
- Regenerate Java from `.avsc` files. Verify current Avro records with Confluent framing.
- Define Cassandra key evolution and compatibility checks before relying on new persisted state.
- Validate new configuration at startup and document its environment overrides.
- Update operational documentation and security boundaries together with the behavior they describe.
- Run the repository's complete test workflow before calling the increment complete.

## Phase 1: Core Webhook Delivery Loop (IMPLEMENTED WITH KNOWN LIMITATIONS)

Phase 1 is complete and is intentionally not divided into smaller tasks. It provides the minimum end-to-end path from event ingestion to
signed webhook delivery and durable logical-attempt history.

### Tasks

- [x] Expose `POST /api/events` as a local REST API that validates events and publishes Confluent Avro values to the `webhook-events` Kafka topic.
- [x] Key source records by endpoint ID so Kafka preserves per-endpoint ordering within the source topic.
- [x] Consume events in a delivery-worker consumer group and POST opaque JSON payloads to one configured endpoint.
- [x] Sign requests with Standard Webhooks HMAC-SHA256 headers and a configured `whsec_` secret.
- [x] Make one initial delivery attempt plus at most three immediate retries for connection failures, timeouts, HTTP `408`, HTTP `429`, and
  `5xx` responses.
- [x] Treat `2xx` as success and redirects and other `4xx` responses as permanent failures.
- [x] Complete all immediate attempts for one event before processing the next event from the same Kafka partition.
- [x] Publish every logical delivery attempt to `persist-delivery-attempt`. Consume it in a separate group and commit only after confirmed Cassandra persistence.
- [x] Store typed attempt fields and a frozen map of structured audit details. Exclude payloads, receiver bodies, and signing secrets.
- [x] Insert the first audit per event ID and attempt number conditionally, without TTL or overwrite. This does not give exactly-once HTTP delivery.
- [x] Expose `POST /api/mocked-webhook-receiver` as a public local receiver that verifies signatures and acts as the default development
  destination.
- [x] Require Kafka acknowledgement before accepting an ingest request or completing an attempt publication.
- [x] Preserve at-least-once delivery when a worker stops after an HTTP request but before committing its Kafka offset.
- [x] Use the local Kafka, Confluent Schema Registry, and Cassandra stack. Keep writer IDs and schemas in the Kafka-backed compacted `_schemas` topic.
- [x] Verify Confluent Avro interoperability and schema ID durability across a registry restart.

### Known limitations

- Immediate attempt numbers run from 1 through 4 for each consumption of a source event. If Kafka redelivers the source record, numbering
  starts again at 1.
- Cassandra deduplicates `(event_id, attempt_number)`. A repeated physical HTTP request caused by source-record redelivery can therefore
  share a logical attempt number and does not create another database row.
- HTTP delivery happens before attempt publication and source-offset commit. A failure between those operations can leave the first
  physical request without an attempt record before Kafka redelivers the source event. This is expected at-least-once behavior, not
  complete physical-request auditing.
- The attempt limit and response-detail size limit are fixed implementation constants.
- Topic partition and replication settings are externally configurable, while the current 7-day event retention and 30-day attempt
  retention are fixed in code.
- Retries are immediate and have no durable scheduling state.
- There is no retry topic, dead-letter queue, replay, endpoint management, production security, tenant isolation, or strict FIFO mode.
- Endpoint configuration and tenant identity are single configured values rather than managed or authenticated runtime state.

## Phase 2: Retry Topology, Dead-Letter Queue, and Replay (IMPLEMENTED)

Phase 2 is split because contracts, retry consumption, retry publication, terminal retention, dead-letter persistence, and replay each have
a separate testable boundary. The subphases must be implemented in order. Retry attempts are sequential within a single non-redelivered
chain, not across duplicate copies of the same event. Later events for the same endpoint may pass an event waiting for delayed retry.
Strict FIFO is deferred to Phase 6.

### Phase 2A: Delivery-state contracts and Kafka topology (IMPLEMENTED)

**Goal:** Add the contracts and infrastructure required by delayed retries without changing delivery behavior yet.

#### Tasks

- [x] Include nullable timestamp-millis `nextEligibleAt` defaulting to `null`, integer `deliveryAttemptCount` defaulting to `0`, and
  integer `replayCount` defaulting to `0` in `WebhookEvent`.
- [x] Include integer `retryCount` defaulting to `0`, integer `replayCount` defaulting to `0`, and boolean `deadLettered` defaulting
  to `false` in `DeliveryAttempt`.
- [x] Use numeric writer IDs and pinned references, not an explicit schema-version field.
- [x] Persist the new attempt audit fields without storing customer payloads or signing secrets.
- [x] Add `gregor.webhook.maximum-attempts`, default it to `4`, accept values from `1` through `4`, and reject other values at startup.
- [x] Add retry retention through `gregor.kafka.topics.retry-retention` and `KAFKA_RETRY_TOPIC_RETENTION`, default it to 7 days, and require
  it to be greater than 1 hour.
- [x] Add dead-letter retention through `gregor.kafka.topics.dead-letter-retention` and `KAFKA_DEAD_LETTER_TOPIC_RETENTION`, default it to
  30 days, and require at least `1ms` and a supported Cassandra TTL. Round Kafka dead-letter retention up to milliseconds.
- [x] Declare `webhook-events-retry-1m`, `webhook-events-retry-10m`, `webhook-events-retry-1h`, and
  `webhook-events-dead-letter` with delete cleanup, the configured default partition count and replication factor, and the appropriate
  configured retention.
- [x] Use the established hand-built Camel topology and existing partition/replication configuration; do not introduce a second listener
  model through Spring Kafka `@RetryableTopic`.
- [x] Add wire contract, topic-configuration, persistence-mapping, and startup-validation tests.

#### Completion gate

The contracts, validated settings, Cassandra audit fields, and Kafka topics support Phase 2. Independent Confluent consumers decode published values.

#### Status notes

- The attempt limit and both new retention values are now validated configuration. This supersedes the fixed-constant attempt-limit
  entry in the Phase 1 known limitations. The response-detail size limit remains a fixed constant.
- The three retry topics and the dead-letter topic exist with no producers and no consumers.
- Retryable failures still run immediately inside one consumption, so every Phase 1 duplicate-delivery window is unchanged.

### Phase 2B: Envelope-driven delivery state and attempt numbering (IMPLEMENTED)

**Goal:** Make delivery state and logical attempt numbering come from the durable event envelope while the immediate loop still performs
delivery.

#### Tasks

- [x] Initialize every delivery-state field on ingestion and treat the envelope as the only source of delivery state.
- [x] Derive the logical attempt number of each HTTP request from `deliveryAttemptCount` instead of an in-memory route counter.
- [x] Advance `deliveryAttemptCount` on the envelope carried through the delivery route so numbering stays cumulative for later tiers.
- [x] Capture the completion time of each HTTP request so a later increment can measure delay eligibility from the preceding failure.
- [x] Reject impossible envelope state, such as negative counters or a delivery count already at the configured maximum, without issuing an
  HTTP request, and define its operational handling.
- [x] Keep outcome classification exactly as Phase 1 defines it: `2xx` succeeds; connection failures, timeouts, `408`, `429`, and `5xx`
  retry; redirects and other `4xx` responses are terminal.
- [x] Publish attempts with the envelope-derived attempt number and the envelope's `retryCount` and `replayCount` values.
- [x] Test cumulative numbering, rejected envelope state, unchanged classification, unchanged attempt deduplication, and unchanged
  offset-commit ordering.

#### Completion gate

Attempt numbering and delay inputs come from the event envelope, while externally observable delivery behavior is still the Phase 1
immediate loop.

#### Status notes

- An envelope with impossible delivery state is discarded loudly: one ERROR log line carrying the event, tenant, endpoint, all three counters, and the configured maximum, followed by a source-offset commit. Rejection never throws, because
  `break-on-first-error: true` with manual commit and `disableRedelivery()` would otherwise redeliver the record forever and stall the partition. Later Phase 2 increments replace this discard with dead-letter publication.
- `gregor.webhook.maximum-attempts` now bounds the cumulative `deliveryAttemptCount` carried by the envelope instead of a per-consumption counter.
- Nothing republishes an updated envelope yet, so a redelivered source record still arrives with `deliveryAttemptCount=0` and restarts at logical attempt `1`. The Phase 1 known limitation about restarted numbering is unchanged.
- The captured HTTP completion instant is in-memory state for one consumption only. It is not persisted, published, or logged.
- The recursive immediate retry path remains until Phase 2D, so one consumption still performs up to `gregor.webhook.maximum-attempts` HTTP requests and every Phase 1 duplicate-delivery window is unchanged.
- At Phase 2B completion, the three retry topics and the dead-letter topic had no producers and no consumers.

### Phase 2C: Retry-tier consumers and eligibility gate (IMPLEMENTED)

**Goal:** Make the three retry topics consumable and time-gated before anything publishes to them.

#### Tasks

- [x] Add one consumer route per tier with its own consumer group, using the established hand-built Camel topology rather than Spring Kafka
  `@RetryableTopic`.
- [x] Enforce `nextEligibleAt` before an HTTP request, and document the waiting mechanism together with its effect on consumer liveness and
  poll-interval limits.
- [x] Run overdue records immediately after startup, partition assignment, or recovery.
- [x] Reject malformed retry envelopes without issuing an HTTP request, and define their operational handling explicitly.
- [x] Route eligible retry records through the shared delivery path so classification, attempt publication, and numbering match the source
  path.
- [x] Require attempt-publication acknowledgement before committing a retry-topic offset.
- [x] Test the eligibility boundary before, exactly at, and after the eligible instant, plus overdue records at startup, malformed records,
  per-tier consumer groups, and offset-commit ordering.

#### Completion gate

Every retry topic has a working, time-gated consumer and per-tier consumer group, while no producer publishes to it yet and automatic
delivery behavior is unchanged.

#### Status notes

- `webhook-events-retry-1m`, `webhook-events-retry-10m`, and `webhook-events-retry-1h` each have an active consumer group with the same name as its topic.
- No service route produces a retry or dead-letter record. The dead-letter topic has no consumer.
- `camel.component.kafka.max-poll-interval-ms` defaults to 75 minutes. The maximum permitted eligibility wait is the configured interval minus five minutes and defaults to 70 minutes.
- Eligibility waiting is synchronous. A wait blocks all partitions assigned to that consumer. Other consumers in the same group and all other consumer groups continue independently.
- A malformed retry envelope has impossible delivery state, a null `nextEligibleAt`, or a `nextEligibleAt` after the maximum permitted wait. The route writes one sanitized ERROR log line, discards the envelope without HTTP or downstream publication, and commits the retry offset. A topic and `retryCount` mismatch remains valid.
- An interrupted wait restores the thread interruption state and fails the exchange. The retry offset stays uncommitted, and Kafka redelivery evaluates eligibility against the current time.
- The source route remains connected directly to the delivery route. It does not evaluate or wait for `nextEligibleAt`.
- Recursive immediate retries remain active through the configured cumulative maximum.
- Retry delivery completes HTTP before attempt-publication acknowledgement and completes all attempt publications before retry-offset commit. A failure in this window can repeat the physical request with the same `webhook-id` and logical attempt number.

### Phase 2D: Kafka-backed delayed retry cutover (IMPLEMENTED)

**Goal:** Replace recursive immediate retries with durable, endpoint-keyed Kafka retry tiers.

#### Tasks

- [x] After a retryable failure, publish an updated event to the next retry topic with the same event ID, tenant ID, endpoint ID, payload,
  and endpoint Kafka key.
- [x] Derive `nextEligibleAt` from the captured completion time of the failed request and the fixed 1-minute, 10-minute, and 1-hour tier
  delays.
- [x] Advance `retryCount`, select the tier from it, and honor `gregor.webhook.maximum-attempts` so lower values use a shorter tier subset.
- [x] Remove the recursive immediate retry path so one consumption performs at most one HTTP request.
- [x] Ensure retry-publication and attempt-publication acknowledgement precede the consumed offset commit.
- [x] Verify that a delayed event does not block a later event for the same endpoint and document this non-FIFO behavior.
- [x] Document every duplicate-delivery window created by publishing a retry record after the HTTP request.
- [x] Test all tiers, every valid maximum-attempt setting, restart recovery, source redelivery, retry-publication failure, endpoint keys,
  and offset-commit ordering.

#### Completion gate

Automatic delivery uses one immediate attempt followed by the configured subset of the fixed 1-minute, 10-minute, and 1-hour tiers. An
exhausted event stops after its final tier and produces no dead-letter record yet.

### Phase 2E: Dead-letter publication for terminal events (IMPLEMENTED)

**Goal:** Retain every terminal delivery generation durably in Kafka.

#### Tasks

- [x] Publish exhausted retryable events to the dead-letter topic with the same identity, payload, cumulative counters, and endpoint Kafka
  key.
- [x] Publish permanently failed events to the dead-letter topic without a further retry publication.
- [x] Mark the terminal attempt record as dead-lettered and leave every earlier attempt record unchanged.
- [x] Keep payloads opaque to delivery workers. Use only Gregor-generated failure details in attempt records.
- [x] Ensure dead-letter and attempt publication are acknowledged before the consumed offset commits.
- [x] Define behavior when dead-letter publication fails, and never drop a terminal event silently.
- [x] Test exhaustion from each tier, permanent failure on the first attempt, publication failure and redelivery, duplicate dead-letter
  records, and terminal attempt flags.

#### Completion gate

A committed terminal result has an acknowledged dead letter and terminal attempt, independently of Cassandra persistence.

### Phase 2F: Dead-letter occurrence model and envelope codec (IMPLEMENTED)

**Goal:** Keep the exact event datum and writer identity for one terminal delivery generation.

#### Tasks

- [x] Define a Cassandra occurrence keyed by event ID and replay generation with a distinct occurrence ID locator.
- [x] Retain the Kafka timestamp, exact deadline, replay state, numeric writer schema ID, and original unframed binary Avro datum.
- [x] Resolve the exact writer ID with pinned transitive references. Store no schema JSON, Kafka headers, or signing material.
- [x] Provide internal retained lookups by occurrence ID, logical key, and highest retained replay generation.
- [x] Verify decoding with pinned references after newer reference versions are registered.

#### Completion gate

All retained lookups return the original occurrence and writer data. The binary datum decodes with the original reference graph.

### Phase 2G: Idempotent dead-letter persistence (IMPLEMENTED)

**Goal:** Confirm the retained first write before committing its Kafka offset.

#### Tasks

- [x] Consume the dead-letter topic in a separate group without calling the receiver.
- [x] Conditionally insert the canonical row and occurrence ID locator in one Cassandra partition and batch. Reject collisions with other logical keys.
- [x] Validate the frame, schema, datum, identity, and Kafka timestamp before expiry or persistence decisions.
- [x] Leave offsets uncommitted when persistence is unconfirmed. Retry a pending record before later records on its partition after resume. Use broker offsets on restart.
- [x] Verify retained duplicates, colliding IDs, and recovery after failed persistence or a lost offset commit.

#### Completion gate

A retained record commits only after confirmed persistence or confirmation of its first write. Duplicate delivery does not change stored columns, write identity, or TTL.

### Phase 2H: Exact retained reads and Cassandra TTL (IMPLEMENTED)

**Goal:** Keep exact logical expiry and expire data independently of Gregor.

#### Tasks

- [x] Store the deadline as epoch seconds and nanoseconds. Exclude rows at and after that instant. Filter before choosing the latest retained generation.
- [x] Skip storage for valid expired records. Keep existing deadlines and TTL unchanged on redelivery and configuration changes.
- [x] Give canonical and locator rows the same padded whole-second Cassandra TTL. Reject unsupported retention at startup.
- [x] Verify exact fractional boundaries, paging fallback, clock skew allowance, and expiry of both rows without Gregor.

#### Completion gate

No retained lookup returns an expired row. Cassandra TTL expires both rows independently of Kafka log retention and Gregor processes.

### Phase 2I: Single-occurrence replay API (IMPLEMENTED)

**Goal:** Accept at most one durable replay command per retained dead-letter occurrence. Give the same delivery a fresh attempt budget.

#### Delivery identity and attempt budget

- [x] Define `(tenantId, eventId, endpointId)` as the stable delivery key, with one delivery per endpoint per source event. Keep
  `eventId` for grouping and `endpointId` as the Kafka key. Preserve the delivery key through retries, replay, attempts, and dead letters.
- [x] Evolve Cassandra keys to deduplicate attempts by delivery key, replay generation, and attempt number. Deduplicate occurrences by delivery key and replay generation. The new keys require the destructive local reset (`docker compose down -v --remove-orphans`, then `docker compose up -d --wait`). No backfill or migration exists. Do not import former backend state.
- [x] Keep `deliveryAttemptCount` cumulative along the replay chain. Apply `gregor.webhook.maximum-attempts` per generation in both the
  delivery guard and the retry planner. Use the cumulative count as the generation attempt count for generation-zero envelopes.
- [x] Start replay at the next generation with its own attempt budget, reset retry tier and next-eligible time, and preserve the original
  event metadata, payload bytes, cumulative attempt count, and `webhook-id`. Carry the generation and counters through retry envelopes,
  attempt records, and dead letters.
- [x] Verify that duplicate dead-letter publications and replay admission leave the occurrence ID of a retained occurrence unchanged, and that independent deliveries stay separate when they share an event ID but have different endpoints or tenants.

#### Replay acceptance and publication

- [x] Expose `POST /api/dead-letter-occurrences/{occurrenceId}/replay` with an empty body. Use Cassandra conditional admission for the exact source occurrence. Check retention at admission against the exact stored deadline, not whole-second TTL. Never substitute a newer occurrence.
- [x] Atomically mark acceptance and create one durable command per source occurrence ID. Co-locate both writes in one Cassandra partition or use an equivalent atomic conditional design. Do not extend source TTL.
- [x] Assign the command ID and generation once. Keep the command payload independent of occurrence expiry until Kafka confirms publication. Do not store signing secrets.
- [x] Return `202 Accepted` with `eventId` and `replayCommandId` only after durable acceptance. Return `404` for unknown or expired, `409` for retained and already accepted, and `503` for unconfirmed acceptance.
- [x] Publish durable commands to `webhook-events` keyed by `endpointId`. Recover pending commands after restart and retry with the same command ID, delivery key, and generation. Mark publication only after Kafka acknowledges it. HTTP delivery remains at least once.
- [x] Document trusted-local access until Phase 5A adds authentication, and the acceptance, publication, and command payload guarantees.
- [x] Test concurrent requests, unknown and expired occurrences, retention races, no-secret handling, and failed conditional admission. Verify that an admitted command remains publishable after source expiry and that rejected admission publishes nothing.
- [x] Test retry after a lost response when a newer occurrence exists. Verify that the retry never accepts the newer occurrence.
- [x] Test a Kafka outage and a relay crash after acknowledgement but before recording publication. Verify that accepted work survives
  and that resends preserve the command ID and generation.
- [x] Test that a replay of an exhausted delivery gets the full attempt budget and continues numbering from the retained occurrence.

#### Completion gate

A retained occurrence can create at most one durable replay command without extending its TTL. Verify all four HTTP statuses, endpoint-scoped deduplication, concurrency and retention races, and recovery of pending commands after restart. Kafka acknowledgements control publication confirmation. Replay keeps the original delivery key, cumulative numbering, and a fresh generation budget.

#### Status notes

- Attempts use the Cassandra primary key `((tenant_id, event_id, endpoint_id), replay_count, attempt_number)`. Dead-letter occurrences use `((bucket), row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count)` with canonical rows (kind `0`), locators (kind `1`), and replay commands (kind `2`). Data written before these keys requires the destructive local reset with Gregor stopped: `docker compose down -v --remove-orphans`, then `docker compose up -d --wait`. No backfill or migration exists. Gregor never rewrites the occurrence ID of a retained occurrence.
- Admission uses only Cassandra. One logged batch at `LOCAL_QUORUM` with `LOCAL_SERIAL` checks the exact canonical row and locator and inserts a TTL-free command row in the locator's partition. The guards rewrite no source cell and do not extend source TTL. The exact deadline is checked again immediately before the batch. Expiry takes precedence over conflict.
- The bundled Kafka budget is 1,049,600 bytes (`ReplayEventRecord.KAFKA_REQUEST_BYTES`, `camel.component.kafka.max-request-size`, and the broker `KAFKA_MESSAGE_MAX_BYTES`). Startup fails if the producer `max.request.size` is smaller. Admission checks the stored maximum datum size of the next generation's event envelopes and attempt records against this budget and returns `503` without a write when it does not fit.
- Admission reserves the fixed four-attempt budget (`WebhookProperties.MAXIMUM_ATTEMPTS`) for the next generation, regardless of `gregor.webhook.maximum-attempts`. A retained occurrence whose cumulative `deliveryAttemptCount` exceeds `Integer.MAX_VALUE - 4`, whose `replayCount` is `Integer.MAX_VALUE`, or whose counters are invalid returns `503` without a write while retained and `404` at or after its deadline.
- The relay route `replay-command-relay` runs `timer:replay-commands` with a 1-second initial delay and 1 second between the end of one scan and the start of the next. Each scan reads pending commands at `LOCAL_QUORUM` in pages of 32 and publishes them to `webhook-events` keyed by `endpointId`. A failed row stays pending for the next scan.
- The relay clears the pending flag, writer schema ID, and datum bytes only after Kafka acknowledgement and a confirmed conditional Cassandra update. A publication failure without a known acknowledgement leaves the command pending, so the resend can be the first Kafka copy or a duplicate. An acknowledged publication whose Cassandra confirmation fails or is lost is sent again on a later scan or after restart. Every copy carries the same command ID, delivery key, and generation and can repeat physical HTTP with the original `webhook-id`. Attempt and occurrence deduplication by delivery key and generation keeps the first audit and occurrence write.
- A `503` can leave a durable command when Cassandra applied the batch but Gregor could not confirm it. A repeated request then returns `409` while the source is retained.
- The replay API is unauthenticated and performs no authorization or tenant resolution. It is for trusted local use only until Phase 5A adds authentication.

### Phase 2J: Replay-aware delivery auditing (IMPLEMENTED)

**Goal:** Make repeated generations of one delivery independently auditable.

#### Tasks

- [x] Keep a distinct Cassandra occurrence and first-write audit history per replay generation. Preserve exact occurrence deadlines.
- [x] Record replayed attempts in the normal attempt stream; do not create a synthetic attempt for replay acceptance.
- [x] Verify that `webhook-id` stays stable and that each physical request computes its timestamp and signature anew.
- [x] Document cumulative numbering, generation-scoped deduplication, and how replay acceptance and publication interact with dead-letter
  retention.
- [x] Distinguish logical attempt history from physical request counts in `README.md`.
- [x] Test duplicate publications and independent histories across generations.
- [x] Test repeated exhaustion and replay across at least two replay generations through the replay API.
- [x] Test stable identity with fresh signatures across physical requests of one delivery.

#### Completion gate

Repeated generations have independent attempt histories and dead-letter occurrences. Each source occurrence permits at most one durable
replay acceptance, and all Phase 2 acceptance criteria pass.

#### Status notes

- Phase 2I delivered the generation-scoped storage. Attempts are keyed by delivery key, `replay_count`, and `attempt_number`. Dead-letter occurrences are keyed by delivery key and `replay_count`, and each keeps its exact deadline. `CassandraAuditIntegrationTests.isolatesAttemptsAndOccurrencesByTenantEndpointAndGeneration` and `DeadLetterRetentionIntegrationTests` cover first writes and deadlines per generation.
- Replay admission writes no attempt row. Replayed attempts continue the cumulative numbering in the normal attempt stream. `ReplayDeliveryIntegrationTests.deliversAFullFreshBudgetWithCumulativeAuditsAndRejectsAnExhaustedReplayOnTheSourceTopic` covers one replay generation.
- Duplicate dead-letter publications and replay command resends are covered by `CassandraAuditIntegrationTests.overlappingOccurrencesKeepOneWholeFirstWriteAndOnlyOneLocator` and `ReplayRelayIntegrationTests.recoversFromUnconfirmedPublicationUsingTheDurableMarker`.
- `RestComponent.sendWebhook` reads the clock and signs on every call with `webhook-id` set to the event ID. `RestComponentTests.keepsTheWebhookIdAndSignsEachPhysicalRequestForItsOwnTimestamp` sends one envelope twice and then a later attempt, with a real `SignatureComponent` and a clock that advances by at least one whole second between requests. Every request keeps `webhook-id`, and each carries its own timestamp and a signature that verifies only against that timestamp.
- `ReplayGenerationsIntegrationTests.auditsRepeatedExhaustionAndReplayRegardlessOfEndpointHealth` exhausts a source record, replays the generation-0 occurrence through the API, exhausts again, replays the generation-1 occurrence through the API, exhausts generation 2, and replays the generation-2 occurrence successfully. It runs with an absent, `HEALTHY`, `DEGRADED`, and `UNHEALTHY` health record. It verifies independent attempt histories and dead-letter occurrences per generation, `409` without publication on repeated replay requests, and stable `webhook-id` with distinct timestamps and matching signatures on every physical request.
- The `README.md` section "Logical attempts and physical requests" separates logical attempt rows from physical HTTP requests.

## Phase 3: Endpoint Health and Delivery Protection (PARTIALLY IMPLEMENTED)

Phase 3 is split so that every protection mechanism gets a durable state model before it is allowed to change delivery decisions. This order
avoids implementing circuit breakers, disablement, or rate limits before there is trustworthy endpoint state to support them. Plan endpoint state and projections in Cassandra. Use conditional transitions and fencing wherever workers coordinate ownership or act on a state revision.

### Phase 3A: Endpoint health state model and projection (IMPLEMENTED)

**Goal:** Build a reliable endpoint-health projection from delivery results before allowing it to affect routing.

#### Tasks

- [x] Define endpoint health states, the result signals that affect them, rolling windows, consecutive-failure counters, and recovery rules.
- [x] Decide whether Cassandra alone is authoritative or a compacted Kafka state topic is also required. Document ownership and recovery for either choice.
- [x] Add a durable endpoint operational-state model that is separate from immutable attempt history.
- [x] Update Cassandra health state idempotently with conditional writes from attempt events, including duplicates, retries, replay generations, and out-of-order persistence.
- [x] Define the meaning and bounds of recent-failure information, and keep it free of payloads and signing secrets.
- [x] Keep the projection non-authoritative: no delivery decision reads it in this increment.
- [x] Test state transitions, duplicate attempt events, concurrent updates, restart recovery, stale events, and tenant/endpoint key
  correctness.

#### Completion gate

A durable, idempotent health projection exists and is verified against the attempt stream, while no routing decision and no API reads it.

#### Status notes

- Signals come from the stored first-write attempt row. Their identity within an endpoint is event ID, replay count, and attempt number.
- The window is 24 hours back from the newest signal, inclusive, with at most 100 signals. It does not use the wall clock.
- `UNHEALTHY` needs 5 consecutive failures. `HEALTHY` needs no retained failure or 3 consecutive successes. Any other case is `DEGRADED`.
- The transition time is the newest retained signal time when the state changes. It depends on arrival order.
- Recent failures are the newest 10 failures, derived from the retained signals and not stored separately.
- Cassandra alone is authoritative. There is no Kafka health-state topic. The `persist-delivery-attempt` consumer owns the `endpoint_health` table.
- Each update is a serial read followed by a conditional write on the record revision, for at most 10 cycles. An unconfirmed update leaves the Kafka offset uncommitted.
- Recovery is a rebuild of health and breaker state together. `README.md` contains the procedure.
- No delivery decision reads the projection.

### Phase 3B: Endpoint health API and observability (IMPLEMENTED)

**Goal:** Let operators inspect endpoint health without changing delivery behavior.

#### Tasks

- [x] Expose a read-only endpoint-health API with current state, transition time, and sanitized recent-failure information.
- [x] Define pagination, filtering, and response stability for many endpoints.
- [x] Add health transition metrics and logs with bounded cardinality and without endpoint secrets or payloads.
- [x] Document the trusted-local exposure boundary until Phase 5A adds authentication.
- [x] Test API responses against the projection, redaction, unknown endpoints, pagination stability, and metric emission.

#### Completion gate

Operators can inspect trustworthy endpoint health, but health state does not yet suppress or delay delivery.

#### Status notes

- `GET /api/endpoint-health/{tenantId}/{endpointId}` returns one record with its recent failures. `GET /api/endpoint-health` lists records with exact `tenantId` and `state` filters.
- Both paths read at `LOCAL_QUORUM` and never change a record. The projector keeps its `LOCAL_SERIAL` read.
- The storage-attached indexes `endpoint_health_tenant_id_idx` and `endpoint_health_state_idx` are additive. The table key `((tenant_id, endpoint_id))` and existing rows do not change.
- A cursor holds the partition token, tenant ID, and endpoint ID of the last returned item. The next page starts at the same token and skips rows with that token only at or before the cursor key.
- An invalid record returns `503` from the single read. The list returns it as an item with only its two IDs and `invalid: true`, and the traversal continues.
- The counter `gregor.endpoint.health.transitions` and one `INFO` line record each confirmed transition. Recording is best effort. A failure does not fail or repeat the projection.
- `/actuator/metrics` is the only exposed actuator endpoint.
- Webhook client metrics do not contain the receiver host. The `client.name` tag is always `none`.

### Phase 3C: Circuit-breaker state machine and coordination (IMPLEMENTED)

**Goal:** Make breaker state correct and shared before it can block a request.

#### Tasks

- [x] Define configurable closed, open, and half-open thresholds, windows, cooldowns, and probe limits, and validate them at startup.
- [x] Derive breaker transitions from health signals with an explicit clock and documented time source.
- [x] Fence breaker ownership and conditionally apply Cassandra state transitions across worker instances, restarts, and Kafka rebalances.
- [x] Persist breaker state durably and document its relationship to the health projection.
- [x] Ship breaker state without changing delivery behavior in this increment.
- [x] Test threshold boundaries, concurrent writers, cooldown expiry, restart recovery, and clock movement.

#### Completion gate

Breaker state is durable, coordinated across workers, and verified by tests, while delivery behavior is unchanged.

#### Status notes

- The settings bind under `gregor.webhook.circuit-breaker`. Startup validates all five. `half-open-maximum-probes` has no effect in this increment.
- The breaker uses the signals retained in `endpoint_health`, not the health state. Transitions use `attemptedAt` and stored times, never the wall clock.
- Cassandra table `endpoint_circuit_breaker` is the only authority. It stores `CLOSED` and `OPEN`. `HALF_OPEN` is derived from `open_until`.
- The first opening creates the row. An endpoint without a row is `CLOSED`. There is no backfill.
- Each cycle reads the breaker and then health serially, then writes conditionally on the breaker revision, for at most 10 cycles.
- The order is attempt row, health record, breaker, offset commit. An unconfirmed breaker update leaves the Kafka offset uncommitted.
- The counter `gregor.endpoint.circuit.breaker.transitions` and one `INFO` line record each confirmed transition on a best-effort basis.
- Recovery is a rebuild of health and breaker state together. `README.md` contains the procedure.

### Phase 3D: Circuit-breaker enforcement in delivery (IMPLEMENTED)

**Goal:** Stop repeatedly calling a known-unhealthy endpoint while continuing to process unrelated endpoints.

#### Tasks

- [x] Check breaker state before HTTP delivery and route an open-breaker event into the delayed path without making a request.
- [x] Decide whether a breaker deferral consumes retry budget and how it is audited; never represent a skipped request as a physical HTTP
  attempt.
- [x] Define deferral behavior for initial delivery, each retry tier, and replayed generations.
- [x] Ensure an unhealthy endpoint cannot block unrelated endpoints that share a Kafka partition.
- [x] Test open-breaker bypass, retry-budget semantics, partition sharing, offset-commit ordering, and dead-letter interaction.

#### Completion gate

Repeated failures open an endpoint-specific breaker, delivery is deferred according to documented semantics, and healthy endpoints continue
without interruption.

#### Status notes

- The shared delivery path reads the breaker at `LOCAL_QUORUM` immediately before HTTP, for initial, retry, and replayed deliveries.
- `OPEN` defers the event to an existing retry topic without an HTTP request. `nextEligibleAt` is never after `open_until` and never exceeds the normal delay of the topic.
- A deferral changes only `nextEligibleAt`. It uses no retry budget, creates no attempt record, and never publishes a dead letter. There is no deferral limit.
- Unreadable breaker state delivers as `CLOSED` with one `WARN` line. An interrupted read fails processing and leaves the offset uncommitted.
- The order is deferral acknowledgement, then offset commit. A lost acknowledgement or failed commit can duplicate a deferred copy.
- The counter `gregor.webhook.delivery.deferrals` and one `INFO` line record each acknowledged deferral on a best-effort basis.

### Phase 3E: Half-open probing and breaker recovery (IMPLEMENTED)

**Goal:** Recover a breaker automatically without stampeding a recovering endpoint.

#### Tasks

- [x] Claim bounded half-open probes per endpoint with expiring claims, conditional state, and fencing across concurrent workers.
- [x] Close the breaker on probe success and reopen it with the documented cooldown on probe failure.
- [x] Ensure probe selection neither starves an endpoint nor duplicates probe work.
- [x] Record probe attempts in the normal attempt stream.
- [x] Test probe limits under concurrency, failed probes, flapping endpoints, recovery, and restart during a probe window.

#### Completion gate

Breakers close or reopen from bounded probe results, and a recovering endpoint receives no more concurrent probes than configured.

#### Status notes

- A `HALF_OPEN` delivery requires a confirmed probe claim before HTTP. `half-open-maximum-probes` limits the unexpired claims per endpoint.
- The hold is the longer of `cooldown` and `response-timeout + 5s`. Only expiry releases a slot. A result never frees it early.
- Claims are stored in the `endpoint_circuit_breaker` row and share its revision. Each claim cycle reads the row serially, then writes conditionally on the revision, for at most 10 cycles.
- Breaker transitions keep all claims. Claims survive reopening, closing, and restart. A rebuild clears them.
- An event without a free slot is deferred until a slot expires. An unconfirmed claim makes no HTTP request and defers the event for one minute.
- A probe is an ordinary attempt. It uses retry budget, and its result closes or reopens the breaker through the normal attempt stream.
- A crash or failed commit after probe HTTP can create a deferred copy that repeats HTTP later. A lost acknowledgement or failed commit can duplicate a deferred copy.
- The counter `gregor.endpoint.circuit.breaker.probes` and one `INFO` line record each confirmed claim on a best-effort basis. Each unconfirmed claim writes one `WARN` line.

### Phase 3F: Endpoint lifecycle model and operator API (IMPLEMENTED)

**Goal:** Let operators disable and recover endpoints deliberately with durable, auditable state.

#### Tasks

- [x] Define enabled, manually disabled, automatically disabled, and recovery states with reason, actor, and transition timestamps.
- [x] Add inspect, disable, and re-enable operations with version-checked Cassandra writes.
- [x] Publish auditable lifecycle transitions and expose sanitized recent-failure context.
- [x] Keep write operations restricted to trusted operational use until Phase 5 adds authentication and authorization.
- [x] Test repeated commands, concurrent conflicting commands, restart persistence, and audit completeness.

#### Completion gate

Endpoint lifecycle state is durable, operator-controllable, and auditable, while the delivery path does not consult it yet.

#### Status notes

- `GET /api/endpoint-lifecycle/{tenantId}/{endpointId}` inspects one endpoint. `POST` to its `/disable` and `/re-enable` subpaths changes the state.
- The states are `ENABLED`, `MANUALLY_DISABLED`, `AUTOMATICALLY_DISABLED`, and `RECOVERING`. No operation sets `AUTOMATICALLY_DISABLED`. Re-enabling from it gives `RECOVERING`.
- Cassandra table `endpoint_lifecycle_transition` has the key `((tenant_id, endpoint_id), revision)`. Each row is both state and audit entry. Rows have no TTL. An endpoint without a row is `ENABLED` at revision 0.
- Each command needs a matching `expectedRevision`. A mismatch returns `409`. A command that does not change the state adds no audit entry.
- Each command cycle reads the state serially, then writes conditionally, for at most 10 cycles. A `503` can leave an applied transition.
- `gregor.webhook.lifecycle.writes-enabled` defaults to `false`, which returns `403` for valid commands. It is a safety switch, not authentication. The actor is an unverified claim.
- Inspection includes at most 10 sanitized recent failures from the health record. An invalid or unreadable health record does not fail the inspection.
- The counter `gregor.endpoint.lifecycle.transitions` and one `INFO` line record each confirmed transition on a best-effort basis.
- No delivery decision reads lifecycle state.

### Phase 3G: Disabled-endpoint delivery semantics (IMPLEMENTED)

**Goal:** Apply disablement consistently to initial delivery, delayed retries, and replay.

#### Tasks

- [x] Define what happens to initial events, delayed retries, and replays received while an endpoint is disabled.
- [x] Enforce that decision before HTTP delivery so a disabled endpoint receives no request.
- [x] Define and implement whether re-enabling releases waiting work automatically or requires operator replay.
- [x] Keep retry-budget, dead-letter, and audit semantics explicit for disabled-endpoint deferrals.
- [x] Test disablement during in-flight retries, re-enable release behavior, replay into a disabled endpoint, and restart mid-deferral.

#### Completion gate

Disablement is consistently applied to initial delivery, retries, and replay, with a defined and tested release path after re-enabling.

#### Status notes

- The shared delivery path reads lifecycle state once at `LOCAL_QUORUM`, before the breaker, for initial, retry, and replayed deliveries. `gregor.webhook.lifecycle.writes-enabled` does not affect enforcement.
- `MANUALLY_DISABLED` and `AUTOMATICALLY_DISABLED` defer the event for 10 minutes to `webhook-events-retry-10m` without an HTTP request. `ENABLED`, `RECOVERING`, and an absent record continue to the breaker check.
- A failed read or an invalid current row defers the event for 1 minute to `webhook-events-retry-1m` with one `WARN` line. A Cassandra outage therefore pauses delivery for every endpoint.
- A non-UUID tenant or endpoint ID skips the lifecycle read and keeps the existing breaker behavior.
- Re-enabling releases waiting events automatically when their stored `nextEligibleAt` is reached. No operator replay is needed. Breaker rules still apply.
- A deferral changes only `nextEligibleAt`. It uses no retry budget, creates no attempt record, and never publishes a dead letter. There is no deferral limit.
- Ingest and replay still return `202` for a disabled endpoint.
- There is no second check before HTTP. A delivery that passed the check before the disablement can still send its request, and its result is processed normally.
- The counter `gregor.webhook.delivery.deferrals` and its `INFO` line include the reason `CIRCUIT_BREAKER`, `ENDPOINT_DISABLED`, or `LIFECYCLE_UNCONFIRMED`.

### Phase 3H: Automatic disablement after sustained failure (IMPLEMENTED)

**Goal:** Disable an endpoint that keeps failing beyond the configured tolerance.

#### Tasks

- [x] Add configurable sustained-failure thresholds or periods that trigger automatic disablement, validated at startup.
- [x] Distinguish automatic from manual disablement in state, audit history, and API responses. Fence automatic transitions against manual updates.
- [x] Define the interaction with circuit breakers so the two mechanisms neither double-count failures nor contend for state.
- [x] Define automatic recovery, or require explicit operator action instead.
- [x] Test manual and automatic races, repeated automatic triggers, breaker interaction, and recovery.

#### Completion gate

Sustained failure durably disables an endpoint with auditable cause, a documented breaker relationship, and an explicit recovery path.

#### Status notes

- The settings bind under `gregor.webhook.automatic-disablement`: `enabled` (`false`), `failure-threshold` (`20`), and `failure-period` (`24h`). Startup validates all three. When enabled, `failure-threshold` must be at least the breaker `failure-threshold`.
- `ENABLED` or `RECOVERING` becomes `AUTOMATICALLY_DISABLED` when the newest unbroken run of retained failures reaches both limits. Retryable and permanent failures count. Only failures after the latest lifecycle transition count.
- The new column `failing_since` in `endpoint_health` stores the start of the failure run. It survives signal trimming. Existing local tables need a reset.
- Recovery requires an operator re-enable, which needs `gregor.webhook.lifecycle.writes-enabled`. The state becomes `RECOVERING`. Three consecutive successes then move it to `ENABLED`. There is no timed re-enabling.
- Automatic transitions use the existing audit table with actor `gregor`, actor type `SYSTEM`, and the cause as the reason. No lifecycle column or API field was added.
- Each evaluation cycle reads lifecycle state and then health serially, then writes conditionally on the next revision, for at most 10 cycles. Disabled states never change automatically.
- The breaker and automatic disablement derive independently from the same health signals. Neither changes the state of the other. Deferrals count toward neither.
- The order is attempt row, health record, breaker, lifecycle evaluation, offset commit. An unconfirmed evaluation leaves the Kafka offset uncommitted and blocks later records on its partition.
- No automatic transition occurs when the newest signal is more than 1 hour older than the worker clock. A rebuild therefore does not disable endpoints for old failures.
- A network outage on the Gregor side can disable every endpoint with traffic.

### Phase 3I: Per-endpoint rate limiting

**Goal:** Keep one endpoint from exceeding its delivery policy.

#### Tasks

- [ ] Select and document a per-endpoint rate-limit algorithm, burst behavior, distributed state model, and clock semantics, and validate
  the configuration at startup.
- [ ] Define whether rate-limited events wait, enter a retry tier, or use a separate eligibility mechanism, including audit and retry-budget
  effects.
- [ ] Preserve the existing ordering contract and clearly document that rate limiting does not provide Phase 6 strict FIFO.
- [ ] Add metrics and operator-visible reasons for rate-limited deferral.
- [ ] Test exact rate boundaries, bursts, concurrent workers, clock changes, restart behavior, and retry interaction.

#### Completion gate

Per-endpoint delivery rates are enforced across workers with documented deferral, audit, and ordering tradeoffs.

### Phase 3J: Slow-endpoint isolation and capacity bounds

**Goal:** Bound worker resource use and maintain healthy-endpoint latency under slow-endpoint load.

#### Tasks

- [ ] Define a repeatable workload with traffic rates, slow-response latencies, and Kafka partition and listener settings. Set a healthy-endpoint
  p99 time-to-first-attempt target measured from source publication to HTTP start. Record a healthy-only baseline.
- [ ] Use a test fixture with healthy and slow destinations on the same Kafka partition. Exercise the real delivery path without depending on
  Phase 5D endpoint management.
- [ ] Bound connection time, response time, in-flight requests, and worker resources per endpoint.
- [ ] Isolate slow endpoints so unrelated endpoints on the same Kafka partition remain eligible for delivery.
- [ ] Define and implement behavior when per-endpoint capacity is exhausted, including saturation signals and deferral.
- [ ] Document the worker capacity model and its interaction with the configured listener concurrency.
- [ ] Run the mixed workload with saturated slow endpoints, including retry eligibility waits, breaker and rate-limit deferrals, and restart
  under load. Check offset safety and report healthy-endpoint latency and resource use against the targets.

#### Completion gate

Under the documented shared-partition workload, healthy endpoints meet the p99 target and resource limits hold. Restart does not lose
accepted work. Deferral and ordering tradeoffs are documented.

## Phase 4: Spring Boot Starter (PLANNED)

Phase 4 covers the shared Avro contract and a direct Confluent Avro publisher. It can proceed in parallel with Phase 3 once the Phase 2 event envelope is stable.

### Phase 4A: Module boundaries and shared event contract

**Goal:** Make the event contract consumable by other applications without duplicating it.

#### Tasks

- [ ] Establish the Gradle module boundaries for the reusable event contract, the starter and auto-configuration, and the service
  application.
- [ ] Package or generate the same Avro contract used by the service without maintaining a divergent envelope definition.
- [ ] Define artifact coordinates, versioning, and the schema-compatibility policy for external consumers.
- [ ] Keep the service build, tests, and runtime behavior unchanged by the module split.
- [ ] Test that the service publishes and consumes identical records after the split and that the contract module carries no service-only
  dependencies.

#### Completion gate

The event contract lives in a separately consumable module, service behavior is unchanged, and no starter is published yet.

### Phase 4B: Starter auto-configuration and direct Kafka publisher

**Goal:** Give Spring Boot applications a conventional, supported way to publish compatible events directly to Kafka.

#### Tasks

- [ ] Define the starter's public producer API, configuration properties, validation, and compatibility policy.
- [ ] Auto-configure a Confluent Avro Kafka producer that uses numeric value framing, `<topic>-value` subjects, the endpoint key, and Kafka acknowledgements.
- [ ] Expose a producer API that creates valid initial envelopes and either returns acknowledgement or reports publication failure without
  false acceptance.
- [ ] Allow applications with custom infrastructure to replace the provided publisher through documented extension points.
- [ ] Add starter slice tests and a sample application proving auto-configuration, override behavior, serialization compatibility, and
  acknowledgement semantics.
- [ ] Document that direct publication is not atomic with the caller's database mutation.

#### Completion gate

A separate Spring Boot application can use the starter to publish an endpoint-keyed Confluent Avro event directly. Verify publisher overrides, compatibility with Gregor, and reporting success only after Kafka acknowledgement.

## Phase 5: Portal, Multi-Tenancy, and Schema Validation (PLANNED)

Phase 5 is split the most because it combines security, control-plane data, operator APIs, optional schema validation, production
operations, and a user interface. Security comes first so no capability is exposed before isolation exists, and the portal comes last so it
is built on stable, secured APIs rather than becoming a second control plane.

### Phase 5A: Authentication and credential foundation

**Goal:** Establish authenticated identity before any capability depends on it.

#### Tasks

- [ ] Select the authentication provider and protocol, and define user, service credential, role, and permission models.
- [ ] Add tenant and application identities plus scoped credentials with issuance, expiry, revocation, and audit metadata.
- [ ] Add authentication configuration that rejects unauthenticated access to every non-public path.
- [ ] Keep local development usable, including the mocked receiver, and document every temporary allowance explicitly.
- [ ] Test credential issuance, expiry, revocation, malformed and replayed credentials, and clock skew.

#### Completion gate

Every request carries an authenticated principal with resolvable permissions, while capability authorization and tenant isolation follow in
the next increments.

### Phase 5B: Tenant context and database isolation

**Goal:** Derive tenant identity from the principal and enforce isolation in storage.

#### Tasks

- [ ] Derive tenant context from the authenticated principal; stop trusting a configured or caller-supplied tenant as authority.
- [ ] Define tenant-scoped Cassandra partition keys and query paths, including administrative queries.
- [ ] Enforce tenant boundaries in repository access and limit conditional mutations to the tenant's partition scope.
- [ ] Migrate existing single-tenant configuration and data into the tenant model and document the required local reset.
- [ ] Test repository-level isolation, missing tenant context, and cross-tenant identifier probing.

#### Completion gate

No storage path can read or write another tenant's rows, and tenant identity originates only from the authenticated principal.

### Phase 5C: Capability authorization and tenant propagation

**Goal:** Authorize every existing capability and carry tenant context through the whole pipeline.

#### Tasks

- [ ] Authorize every existing API by capability, including ingest, health, endpoint lifecycle, dead-letter access, and replay.
- [ ] Enforce tenant context through ingestion, event envelopes, delivery attempts, dead letters, health state, replay, logs, metrics, and
  tracing.
- [ ] Give Kafka consumers and scheduled jobs explicit tenant scoping instead of ambient authority.
- [ ] Document trusted administrative access and emergency access without adding an unaudited isolation bypass.
- [ ] Add cross-tenant negative tests at controller, service, repository, Kafka-consumer, and operational-tooling boundaries.

#### Completion gate

No authenticated tenant can read, mutate, replay, or infer another tenant's data, and every privileged operation has an auditable identity.

### Phase 5D: Application and endpoint control plane

**Goal:** Replace static endpoint configuration with tenant-scoped managed configuration.

#### Tasks

- [ ] Define tenant-scoped models and lifecycle rules for applications, endpoints, and delivery policies.
- [ ] Add versioned APIs for create, read, update, disable, and delete operations with pagination and concurrency control.
- [ ] Reconcile Phase 3 operational endpoint state with configured endpoint state so control-plane edits do not erase health history.
- [ ] Resolve endpoint configuration in the delivery path from managed state, keeping a documented local development default.
- [ ] Test authorization, concurrent edits, deletion with events in flight, and preservation of health history.

#### Completion gate

Tenants manage real applications and endpoints, and workers deliver using resolved managed configuration.

### Phase 5E: Event types, subscriptions, and ingest resolution

**Goal:** Route ingested events to subscribed endpoints without exposing endpoint configuration to producers.

#### Tasks

- [ ] Define tenant-scoped models and lifecycle rules for event types and subscriptions.
- [ ] Resolve event type and application subscriptions during ingestion. Keep one source `eventId` and create at most one delivery per
  matching endpoint, even when several subscriptions match it. Use the Phase 2I delivery key for each destination.
- [ ] Keep `endpointId` as the Kafka key and preserve the selected delivery key across retries and replay. Give new fan-out deliveries
  distinct `webhook-id` values without changing values already sent to receivers.
- [ ] Keep endpoint destinations and signing secrets invisible to producers.
- [ ] Define behavior for unmatched event types, disabled subscriptions, and subscription changes while events are in retry.
- [ ] Test single-endpoint and multi-endpoint fan-out, duplicate subscription matches, unmatched events, subscription changes mid-retry,
  and per-endpoint keying and ordering. Verify that deliveries sharing an event ID retain independent attempt and dead-letter records
  and that replay affects only the selected occurrence.

#### Completion gate

Producers publish event types and the service resolves subscriptions into independently auditable per-endpoint deliveries under one
source event ID, with unchanged per-endpoint ordering and no configuration leakage.

### Phase 5F: Signing-secret lifecycle

**Goal:** Manage signing secrets safely for the whole delivery path.

#### Tasks

- [ ] Encrypt signing secrets at rest with a documented key-management and key-rotation model.
- [ ] Never return a full existing secret; disclose a secret only once at creation or rotation.
- [ ] Implement signing-secret creation, rotation, overlap/grace behavior, revocation, and auditable operator actions.
- [ ] Keep secrets out of Kafka records, attempt records, dead-letter metadata, API responses, and logs.
- [ ] Test rotation during in-flight retries and replay, revocation, non-disclosure, encryption-key rotation, and audit completeness.

#### Completion gate

Signing secrets are encrypted, rotatable, revocable, never disclosed after creation, and never leave the signing boundary.

### Phase 5G: Destination safety and in-flight configuration changes

**Goal:** Prevent tenant-supplied destinations from reaching protected networks.

#### Tasks

- [ ] Add SSRF protection and destination restrictions covering schemes, ports, redirects, private/link-local addresses, DNS resolution, and
  DNS rebinding.
- [ ] Validate destinations both when configuration is written and immediately before each delivery.
- [ ] Provide an explicit local-development allowance for the mocked receiver and document its production restriction.
- [ ] Define safe behavior for endpoint URL or policy changes while events are in retry, dead-letter, or FIFO queues.
- [ ] Test bypass attempts including redirect chains, rebinding, address-family tricks, and credentials in URLs, plus delivery after a URL
  change.

#### Completion gate

Untrusted destinations cannot be used to reach protected networks, and configuration changes have defined, tested in-flight semantics.

### Phase 5H: Tenant event metadata and history APIs

**Goal:** Let operators inspect event and attempt history through secured APIs.

#### Capacity gate before fixing the API contract

- [ ] Define ingest and read rates, fan-out, retry and replay rates, tenant skew, and retention horizons. Set attempt write-throughput and history p99 targets.
- [ ] Benchmark representative Cassandra tenant/time-bucket query tables, bounded partitions, and cursor reads under concurrent attempt writes. Record throughput and history p99 before choosing filters or sorts.

#### Tasks

- [ ] Add tenant-scoped event metadata storage needed for event inspection without weakening payload-retention rules.
- [ ] Add paginated and filterable APIs for events and delivery attempts with stable sorting and cursor semantics.
- [ ] Bound query cost for large histories with measured partition sizing and cursor reads.
- [ ] Test tenant isolation, pagination stability under concurrent writes, and filter correctness. Verify the implemented queries and
  attempt writes meet the targets under the benchmark workload.

#### Completion gate

Secured, tenant-scoped event and attempt history APIs meet the measured capacity targets without direct database access.

### Phase 5I: Payload visibility, dead-letter access, and authorized replay

**Goal:** Expose terminal state and replay under authorization and explicit payload rules.

#### Tasks

- [ ] Define payload visibility, redaction, encryption, and retention separately from payload-free attempt history.
- [ ] Add paginated and filterable APIs for dead-letter occurrences and replay history.
- [ ] Replace the local replay boundary with authorized replay and record actor, reason, time, source occurrence, and result.
- [ ] Preserve the Phase 2I at-most-once acceptance rules for the selected occurrence under authorization and tenant scoping. Distinguish
  queued replay commands from Kafka publication and delivery outcomes in replay history.
- [ ] Test redaction, expiry, concurrent authorized replay, cross-tenant replay attempts, and recorded replay context.

#### Completion gate

Dead-letter inspection and replay are authorized, tenant-scoped, and fully attributed without weakening at-most-once acceptance.

### Phase 5J: Audit history and API surface normalization

**Goal:** Make privileged change history complete and the API surface consistent enough to build a portal on.

#### Tasks

- [ ] Add immutable audit history for credential, endpoint, subscription, policy, schema, retention, and replay changes.
- [ ] Define audit retention and tamper resistance.
- [ ] Normalize API errors, pagination, sorting, timestamps, and long-running operation behavior for portal consumption.
- [ ] Publish a machine-readable API reference that matches the normalized surface.
- [ ] Test audit completeness across every mutating path, error-shape consistency, and drift between the reference and the implementation.

#### Completion gate

Every privileged change is auditable, and API responses, errors, and pagination behave uniformly across the secured surface.

### Phase 5K: Customer schema registration and compatibility APIs

**Goal:** Let tenants manage event-type schemas in isolation from internal contracts.

#### Tasks

- [ ] Define event-type schema ownership, supported schema formats, versioning, compatibility modes, and registry namespace isolation.
- [ ] Add authorized schema registration, version listing, activation, deprecation, and compatibility-check APIs.
- [ ] Keep customer subjects isolated from the service's internal Confluent subjects.
- [ ] Test tenant namespace isolation, compatibility decisions, invalid schemas, and large schema documents.

#### Completion gate

Tenants can register and evolve their own event-type schemas without touching the service's internal contracts or another tenant's
namespace.

### Phase 5L: Optional ingest validation

**Goal:** Optionally validate customer payloads while keeping delivery workers payload-opaque.

#### Tasks

- [ ] Bind an application event type to an active schema and an explicit validation policy.
- [ ] Validate payloads at ingestion before Kafka acceptance and return stable, bounded validation errors.
- [ ] Store only the schema identity and validation result needed for audit; do not make workers parse customer payloads.
- [ ] Define behavior when the registry is unavailable and when an in-flight event references a deprecated schema.
- [ ] Test compatibility changes, invalid payloads, registry failures, large payloads, and validation-disabled event types.

#### Completion gate

Tenants may opt into deterministic schema validation at ingestion without changing the delivery worker's opaque-payload contract.

### Phase 5M: Service-level objectives and tenant-safe observability

**Goal:** Make reliability measurable without leaking tenant data.

#### Tasks

- [ ] Define service-level indicators and objectives for ingest acknowledgement, queue age, delivery latency, success rate, retries,
  dead-letter volume, replay acceptance and publication recovery, and endpoint health.
- [ ] Add tenant-safe metrics, tracing, and structured logs with bounded cardinality.
- [ ] Add dashboards and alerts mapped to the objectives, with documented operator responses.
- [ ] Test cardinality bounds, label safety, trace propagation across Kafka boundaries, and alert-rule correctness.

#### Completion gate

Reliability targets are defined, measured, and alerted on, with bounded cardinality and no tenant data leakage.

### Phase 5N: Retention, storage scaling, and quotas

**Goal:** Bound storage growth and per-tenant consumption.

#### Tasks

- [ ] Define separate retention policies for metadata, attempts, dead letters, audit history, and optional payload storage.
- [ ] Use Phase 5H results to size Cassandra partitions and set per-table TTL and compaction policies. Document capacity limits.
- [ ] Add capacity limits and quotas for tenants, endpoints, payload size, replay, schemas, and retained history with explicit rejection
  behavior.
- [ ] Repeat the Phase 5H workload with expiry, tombstone, and compaction load. Verify quota rejection at storage limits.

#### Completion gate

Storage growth is bounded by tested retention and partitioning, and per-tenant consumption is capped with predictable rejections.

### Phase 5O: Operational readiness and resilience verification

**Goal:** Prove the service can be operated and recovered under production conditions.

#### Tasks

- [ ] Document joint Kafka and `_schemas` recovery, Cassandra backup and restore, key recovery, incident response, and safe upgrades.
- [ ] Verify restored Kafka records and Cassandra envelopes decode by their original schema IDs and pinned reference versions.
- [ ] Run load, soak, failure-injection, expiry, tombstone, and compaction tests with multiple tenants and slow or failing endpoints.
- [ ] Record the supported operating envelope and the capacity evidence behind it.

#### Completion gate

Recovery procedures are tested, failure injection is survivable, and the supported operating envelope is backed by capacity evidence.

### Phase 5P: Portal foundation and session security

**Goal:** Establish a secure portal shell over the secured APIs.

#### Tasks

- [ ] Select the portal technology and deployment boundary without granting it direct Cassandra, Kafka, or registry access.
- [ ] Implement sign-in, tenant/application selection, authorization-aware navigation, and safe session handling.
- [ ] Add security headers, CSRF protection, content-security-policy, and secure session and cookie configuration.
- [ ] Establish accessibility and browser-support baselines with automated checks.
- [ ] Test authentication flows, session expiry and revocation, authorization-aware navigation, and header and policy enforcement.

#### Completion gate

Users sign in, select a tenant, and navigate only permitted areas, with no privileged data path outside the secured APIs.

### Phase 5Q: Portal control-plane workflows

**Goal:** Support configuration workflows in the portal without creating a second source of truth.

#### Tasks

- [ ] Add application, endpoint, subscription, event-type, and delivery-policy workflows.
- [ ] Add credential and signing-secret workflows that honor one-time secret disclosure.
- [ ] Add schema registration, activation, deprecation, and compatibility-check workflows.
- [ ] Require explicit confirmation and show consequences for destructive actions, secret rotation, and endpoint disablement.
- [ ] Test validation errors, concurrency conflicts, permission-limited views, and confirmation flows.

#### Completion gate

Every supported control-plane workflow is available in the portal, backed only by the secured APIs.

### Phase 5R: Portal delivery-operations views and release

**Goal:** Complete the portal with delivery-operations visibility and a documented deployment.

#### Tasks

- [ ] Add event, attempt, endpoint-health, dead-letter, replay, and audit views with pagination and redaction.
- [ ] Add portal-initiated replay with explicit confirmation, actor recording, and result feedback.
- [ ] Add end-to-end tenant-isolation tests across every portal view and action.
- [ ] Document portal deployment, configuration, upgrades, and troubleshooting.

#### Completion gate

Tenant operators can perform the supported control-plane and delivery-operations workflows through the portal without weakening API
security or creating a second source of truth.

## Phase 6: FIFO Webhook Delivery (PLANNED AS ONE RELEASE UNIT)

Phase 6 should **not** be split into independently deployable subphases. Strict FIFO is only true when sequencing, delayed retries,
terminal release, restart/rebalance recovery, and replay all agree. Shipping any subset as FIFO would create a false ordering guarantee.
The implementation can still be organized into the following internal task groups, but the feature remains disabled until the entire phase
passes its completion gate.

### Task group 1: Ordering semantics and mode configuration

- [ ] Decide whether FIFO is global, per endpoint, or a separate endpoint type, and define how the mode is changed safely.
- [ ] Define the exact ordering boundary, the sequence assignment point, and behavior for concurrently accepted events.
- [ ] Decide whether batching is supported and how partial or total batch failure affects order.
- [ ] Validate the FIFO configuration at startup and define its interaction with existing delivery configuration.

### Task group 2: Blocking contract and operator commitments

- [ ] Publish the throughput, latency, and head-of-line blocking contract before implementation.
- [ ] Define replay placement relative to newer queued events.
- [ ] Define operator actions for skipping, cancelling, dead-lettering, or releasing a blocked event.
- [ ] Define the observable states an operator can see for a blocked endpoint and the guarantees each state implies.

### Task group 3: Durable sequencing state

- [ ] Design durable per-endpoint sequence and blocked-event state without putting signing secrets into Kafka or queue state.
- [ ] Make sequence assignment and release idempotent under source-record redelivery.
- [ ] Define storage growth, indexing, and retention for sequencing state.

### Task group 4: Worker ownership and fencing

- [ ] Ensure exactly one event per FIFO endpoint is eligible for HTTP delivery at a time while unrelated endpoints remain eligible.
- [ ] Define worker ownership, fencing, and state transitions across concurrent instances and partition rebalances.
- [ ] Prevent a lost or delayed owner from allowing a second in-flight delivery for the same endpoint.

### Task group 5: Sequenced initial delivery

- [ ] Gate initial delivery by endpoint sequence.
- [ ] Preserve stable event identity, cumulative attempt history, and at-least-once HTTP behavior.
- [ ] Keep unrelated endpoints on the same Kafka partition eligible for delivery.

### Task group 6: Retries and terminal release

- [ ] Keep the endpoint blocked while the head event waits in any delayed retry tier.
- [ ] Release the next event only after the head event succeeds or is durably dead-lettered.
- [ ] Keep dead-letter persistence, replay generations, and release decisions consistent with each other.

### Task group 7: Protection-mechanism integration

- [ ] Integrate circuit-breaker deferrals without allowing later FIFO events to overtake the head event.
- [ ] Integrate disabled-endpoint handling and re-enable release without reordering queued events.
- [ ] Integrate rate limiting and slow-endpoint isolation with sequence gating and document the combined latency effect.

### Task group 8: Recovery and replay placement

- [ ] Reconstruct blocked endpoints correctly after restart, crash, consumer-group rebalance, and database or Kafka outage.
- [ ] Apply the chosen replay placement atomically and prevent replay from silently violating order.
- [ ] Verify that recovery never releases a later event before the head event reaches a terminal state.

### Task group 9: Safeguards and operator tooling

- [ ] Add maximum blocked duration, queue depth, age, and storage safeguards with explicit operator-visible failure behavior.
- [ ] Add metrics and APIs for queue position, blocked reason, head-event age, retry eligibility, and manual intervention.
- [ ] Make every manual intervention auditable and impossible to apply silently.

### Task group 10: Verification and rollout

- [ ] Test concurrent ingestion for one endpoint, many independent endpoints, all retry tiers, permanent failures, replay, worker crashes,
  rebalances, circuit breaking, disablement, and rate limiting.
- [ ] Prove that no later event is delivered before the current head succeeds or is durably exhausted, including every recovery boundary.
- [ ] Load-test the expected head-of-line blocking and document capacity differences from standard non-FIFO delivery.
- [ ] Roll out behind an explicit disabled-by-default feature flag and verify migration for existing endpoints before enabling it.

### Completion gate

FIFO may be advertised only after end-to-end tests prove the ordering guarantee across initial delivery, delayed retry, dead-lettering, replay,
worker restart, consumer rebalance, and all Phase 3 protection mechanisms. Unrelated endpoints must continue to make progress.

## Cross-phase rules

- Preserve at-least-once delivery semantics. Never claim exactly-once delivery across Kafka and HTTP.
- Use the tenant-scoped delivery key for per-destination state. Keep the source event ID for grouping and the endpoint ID for Kafka keying.
- Keep `webhook-id` stable for a delivery across retries and replay so receivers can deduplicate repeated requests.
- Preserve ordering within one delivery's retry sequence. Allow delayed retries to be overtaken unless strict FIFO is explicitly enabled.
- Keep customer payloads opaque to delivery workers except when optional validation is enabled at ingestion.
- Never include signing secrets in Kafka records, attempt records, dead-letter metadata, API responses, or logs.
- Keep attempt publication and persistence separate from the hot HTTP path through Kafka.
- Treat every API as non-production until it has authentication, authorization, tenant isolation, SSRF controls where applicable, and
  documented exposure rules.
- Evolve Confluent Avro contracts compatibly and preserve writer IDs and pinned versions through Kafka and Cassandra recovery.
- Plan explicit Cassandra key evolution. Preserve durable first writes and their exact deadlines; never silently reinterpret old records.
