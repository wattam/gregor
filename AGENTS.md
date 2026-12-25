## Scope

- Document only current behavior in `README.md`. Omit roadmap references and future work.
- During this development phase, support only the current version of each schema. Update readers, writers, and fixtures together. Do not retain superseded schemas, migration paths, or compatibility code or tests for prior versions.
- Ignore `IMPLEMENTATION-PHASES.md`. Do not read, follow, or update it.
- Never use deprecated APIs, dependencies, commands, or configuration options. Use supported replacements.

## Package structure

Application code lives under `gregor` (`src/main/java/gregor`).

```text
gregor
├── avro                 Kafka record types, Confluent Avro codecs, and registry schema resolution
├── component            Outbound HTTP, webhook signing, Kafka event publishing, occurrence ID generation, health cursors, health and circuit breaker transition recording, probe claim recording, deferral recording, lifecycle request parsing, lifecycle transition recording, and shared helpers
├── config               Spring bean wiring and Kafka topic declarations
│   └── properties       Typed configuration bindings
├── controller           HTTP endpoints
│   └── advice           HTTP exception-to-response mapping
├── dto                  HTTP request and response types, internal route messages and results
├── entity               Cassandra row models
├── exception            Application exceptions
├── repository           Cassandra CQL access
├── route                Camel message flow and Kafka offset commits
└── service              Delivery, deferral, and retry policy, endpoint health, circuit breaker, probe claim, and endpoint lifecycle policy, replay admission and relay, dead-letter handling, and persistence coordination
```

Always update this tree when packages or their responsibilities change.

## Java

- Prefer newer finalized JDK features when they simplify the code. Never use preview or incubator features.
- Use explicit local variable types. Never use `var`.
- Name fields, parameters, and locals after their declared type (`ObjectMapper objectMapper`). If several variables share a type, prefix their roles (`receivedWebhookEvent`, `attemptedWebhookEvent`). Apply the same rule to constants in uppercase snake case (`TEST_RECEIVER`).
- Use plural names for collections, maps, arrays, and similar containers (`List<WebhookEvent> webhookEvents`). Use descriptive names for primitives, boxed primitives, `String`, `Object`, and value types such as `UUID`, `Instant`, and `Duration`.
- Java lines have no maximum length. This overrides any other line limit.
- Never wrap a statement, declaration header, or annotation, including its arguments, parameters, record components, method chains, array initializers, and try-with-resources headers. Only text blocks and the bodies of block lambdas, anonymous classes, and switch expressions may span lines inside one. Camel EIPs follow the rule below.
- Put each statement, enum constant, and type, field, or method annotation on its own line. Keep parameter and record component annotations inline.
- Never put a comment inside a statement, declaration header, or annotation, except in a nested block body. Put it above, and name the item it describes when unclear. A trailing comment after a complete statement is allowed (`Thread.interrupted(); // Reason.`).
- Qualify instance members with `this.` or `super.`. Qualify external statics with their declaring class; leave own statics unqualified. Never use static imports.
- For string and character checks other than equality, use non-deprecated `org.apache.commons.lang3.StringUtils` methods such as `isBlank` and `isEmpty`. For checks moved to `org.apache.commons.lang3.Strings`, use `Strings.CS` for case-sensitive checks (`startsWith`, `contains`) and `Strings.CI` for case-insensitive variants.
- Use `Objects.equals` for non-primitive equality; negate it for inequality.
- Use `Objects.isNull` and `Objects.nonNull` for null checks.
- Prefer Lombok annotations over handwritten constructors, getters, setters, and other boilerplate.
- Use Lombok `@Slf4j` with bracketed fields: `log.info("Published event [id={}]", eventId)`.
- Format Camel routes as EIP trees between `// @formatter:off` and `// @formatter:on`. Indent nested steps four spaces, align `.end()` with its opener, and keep each EIP's calls together (`.choice().when().method(...)`).
- In concrete Camel route classes, declare only `configure()` and methods that take a single `Exchange` parameter.
- Use Jackson 3 (`tools.jackson.databind`), not transitive Jackson 2. Keep core annotations under `com.fasterxml.jackson.annotation`. Inject the configured mapper in production.

## Configuration and tests

- Before reporting a code change as done, run only the tests relevant to it: `bash ./gradlew test --tests 'gregor.service.WebhookServiceTests'`. Do not run the full suite unless asked.
- Only `gregor.integration.*` tests need live Kafka, Confluent Schema Registry, and Cassandra. Run `docker compose up -d --wait` before them. Use isolated fixture identities and topics. Keep tests in all other packages independent of infrastructure.
- Local Docker data is disposable. Reset it without asking whenever needed, and always before verifying a changed persisted schema: stop Gregor, run `docker compose down -v --remove-orphans`, then `docker compose up -d --wait`.
- Add metadata for every `camel.*` key in `application.yaml` to `src/main/resources/META-INF/additional-spring-configuration-metadata.json`; Camel does not supply it.
- Cover status and validation matrices in focused tests. Use full-stack tests for representative wiring and recovery cases. Verify current Avro records with Confluent-framed fixtures. Verify persistence mappings against real Cassandra, exact deadlines with a controlled clock, and independent TTL expiry with bounded polling.
- Use qualified AssertJ `Assertions` calls. Assert behavior with explicit expected values or fixed vectors, not implementation details or log output.
- Do not use fixed sleeps to infer completion or absence. Wait for offsets, rows, or latches with a deadline. Scope shared-infrastructure assertions by event ID or offset delta, not global counts.
