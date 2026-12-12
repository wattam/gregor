package gregor.avro;

import ch.qos.logback.classic.LoggerContext;
import gregor.exception.InvalidWebhookEnvelopeException;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.apache.commons.lang3.StringUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@ExtendWith(AvroClassSecurityExtension.class)
class ConfluentWriterSchemaResolverTests {

    private static final String UNRESOLVED = "Avro writer schema could not be resolved";
    private static final String INVALID = "Avro writer schema is invalid";
    private static final String RECORD = "{\"type\":\"record\",\"name\":\"fixture.Root\",\"fields\":[{\"name\":\"detail\",\"type\":\"fixture.Detail\"}]}";
    private static final String DETAIL = "{\"type\":\"record\",\"name\":\"fixture.Detail\",\"fields\":[{\"name\":\"verified\",\"type\":\"boolean\"}]}";
    private static final String PRIVATE_MARKER = "private-schema-body";
    private static final int MAXIMUM_CACHED_SCHEMAS = 1_024;
    private static final int CONCURRENT_CALLERS = 3;
    private static final Set<Thread.State> WAITING_STATES = EnumSet.of(Thread.State.WAITING, Thread.State.TIMED_WAITING);

    private final RestService schemaRegistryRestService = Mockito.mock(RestService.class);
    private final ConfluentWriterSchemaResolver confluentWriterSchemaResolver = new ConfluentWriterSchemaResolver(new StaticListableBeanFactory(Map.of("registry", this.schemaRegistryRestService)).getBeanProvider(RestService.class));

    @Test
    void retriesUnresolvedRootAndCachesOnlyTheSuccessfulSchema() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenThrow(new IOException(PRIVATE_MARKER)).thenReturn(root("\"long\"", null));

        this.assertFailure(17, UNRESOLVED);
        Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(17).getType()).isEqualTo(Schema.Type.LONG);
        Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(17).getType()).isEqualTo(Schema.Type.LONG);
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(2)).getId(17);
    }

    @Test
    void retriesMissingPinnedReferenceWithoutRegisteringOrLookingUpLatest() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, "AVRO", new SchemaReference("fixture.Detail", "reference-detail", 2)));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 2)).thenThrow(new RestClientException(PRIVATE_MARKER, 404, 40402)).thenReturn(reference(DETAIL));

        this.assertFailure(17, UNRESOLVED);
        Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(17).getField("detail").schema().getField("verified").schema().getType()).isEqualTo(Schema.Type.BOOLEAN);
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(2)).getId(17);
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(2)).getVersion("reference-detail", 2);
        Mockito.verifyNoMoreInteractions(this.schemaRegistryRestService);
    }

    @Test
    void rejectsCyclesAndMismatchedReferenceNames() throws Exception {
        SchemaReference schemaReference = new SchemaReference("fixture.Detail", "reference-detail", 1);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, "AVRO", schemaReference));
        io.confluent.kafka.schemaregistry.client.rest.entities.Schema referencedSchema = reference(DETAIL);
        referencedSchema.setReferences(List.of(schemaReference));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 1)).thenReturn(referencedSchema);
        this.assertFailure(17, INVALID);

        Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 1)).thenReturn(reference(DETAIL.replace("fixture.Detail", "fixture.Other")));
        this.assertFailure(17, INVALID);
    }

    @Test
    void rejectsConflictingDefinitionsEvenInUnusedReferences() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, "AVRO", new SchemaReference("fixture.Detail", "reference-a", 1), new SchemaReference("fixture.Detail", "reference-b", 1)));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-a", 1)).thenReturn(reference(DETAIL));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-b", 1)).thenReturn(reference(DETAIL.replace("boolean", "long")));

        this.assertFailure(17, INVALID);
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"doc\":\"Inline detail\",", "\"aliases\":[\"ArchivedDetail\"],", ""})
    void checksInlineDefinitionsAgainstPinnedReferencesWhileResolvingAnotherReference(String inlineMetadataJson) throws Exception {
        String inlineDetail = DETAIL.replace("\"fields\"", inlineMetadataJson + "\"fields\"");
        String external = "{\"type\":\"record\",\"name\":\"fixture.External\",\"fields\":[{\"name\":\"code\",\"type\":\"long\"}]}";
        String record = """
                        {"type":"record","name":"fixture.Root","fields":[{"name":"detail","type":%s},{"name":"external","type":"fixture.External"}]}
                        """.formatted(inlineDetail);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(record, "AVRO", new SchemaReference("fixture.Detail", "reference-detail", 2), new SchemaReference("fixture.External", "reference-external", 3)));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 2)).thenReturn(reference(DETAIL));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-external", 3)).thenReturn(reference(external));

        if (StringUtils.isEmpty(inlineMetadataJson)) {
            Schema schema = this.confluentWriterSchemaResolver.resolve(17);
            Assertions.assertThat(schema.getField("detail").schema().getField("verified").schema().getType()).isEqualTo(Schema.Type.BOOLEAN);
            Assertions.assertThat(schema.getField("external").schema().getField("code").schema().getType()).isEqualTo(Schema.Type.LONG);
        } else {
            this.assertFailure(17, INVALID);
        }
    }

    @Test
    void resolvesPinnedWriterNamespaceNameBeforeAnInlineEmptyNamespaceHomonym() throws Exception {
        String schemaJson = WebhookEnvelopeFixtures.currentSchemaJsonWith(
                """
                {"name":"inlineContext","type":{"type":"record","name":"ArchivedContext","namespace":"","fields":[{"name":"inlineFlag","type":"boolean"}]}},
                {"name":"registeredContext","type":"ArchivedContext"}
                """
        );
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(schemaJson, "AVRO", new SchemaReference("gregor.avro.ArchivedContext", "reference-archive", 2)));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-archive", 2)).thenReturn(reference(
                """
                {"type":"record","name":"gregor.avro.ArchivedContext","fields":[{"name":"archived","type":"boolean"}]}
                """
        ));

        Schema writerSchema = this.confluentWriterSchemaResolver.resolve(17);
        assertContext(writerSchema.getField("inlineContext").schema(), "ArchivedContext", "inlineFlag");
        assertContext(writerSchema.getField("registeredContext").schema(), "gregor.avro.ArchivedContext", "archived");
        this.assertReadsCurrentValue(17, (byte) 1, (byte) 0);
    }

    @Test
    void retainsPinnedEmptyNamespaceNameWhenAnInlineHomonymUsesTheWriterNamespace() throws Exception {
        String schemaJson = WebhookEnvelopeFixtures.currentSchemaJsonWith(
                """
                {"name":"firstContext","type":"ArchivedContext"},
                {"name":"inlineContext","type":{"type":"record","name":"ArchivedContext","fields":[{"name":"inlineFlag","type":"boolean"}]}},
                {"name":"wrapper","type":"ContextWrapper"}
                """
        );
        SchemaReference archiveReference = new SchemaReference("ArchivedContext", "reference-archive", 2);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(schemaJson, "AVRO", archiveReference, new SchemaReference("gregor.avro.ContextWrapper", "reference-wrapper", 3)));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-archive", 2)).thenReturn(reference(
                """
                {"type":"record","name":"ArchivedContext","fields":[{"name":"archived","type":"boolean"}]}
                """
        ));
        io.confluent.kafka.schemaregistry.client.rest.entities.Schema wrapperSchema = reference(
                """
                {"type":"record","name":"gregor.avro.ContextWrapper","fields":[{"name":"context","type":"ArchivedContext"}]}
                """
        );
        wrapperSchema.setReferences(List.of(archiveReference));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-wrapper", 3)).thenReturn(wrapperSchema);

        Schema writerSchema = this.confluentWriterSchemaResolver.resolve(17);
        assertContext(writerSchema.getField("firstContext").schema(), "ArchivedContext", "archived");
        assertContext(writerSchema.getField("inlineContext").schema(), "gregor.avro.ArchivedContext", "inlineFlag");
        assertContext(writerSchema.getField("wrapper").schema().getField("context").schema(), "ArchivedContext", "archived");
        this.assertReadsCurrentValue(17, (byte) 1, (byte) 0, (byte) 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"JSON", "PROTOBUF"})
    void rejectsNonAvroRootsAndReferences(String schemaType) throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, schemaType));
        this.assertFailure(17, INVALID);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, "AVRO", new SchemaReference("fixture.Detail", "reference-detail", 1)));
        io.confluent.kafka.schemaregistry.client.rest.entities.Schema referencedSchema = reference(DETAIL);
        referencedSchema.setSchemaType(schemaType);
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 1)).thenReturn(referencedSchema);
        this.assertFailure(17, INVALID);
    }

    @Test
    void rejectsMissingReferenceMetadataBeforeRequestingAVersion() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(
                root(RECORD, "AVRO", new SchemaReference(" ", "reference-detail", 1)),
                root(RECORD, "AVRO", new SchemaReference("fixture.Detail", " ", 1)),
                root(RECORD, "AVRO", new SchemaReference("fixture.Detail", "reference-detail", 0))
        );

        for (int index = 0; index < 3; index++) {
            this.assertFailure(17, INVALID);
        }
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(3)).getId(17);
        Mockito.verifyNoMoreInteractions(this.schemaRegistryRestService);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/* private-schema-body */", "\u0000", "true"})
    void rejectsTrailingNonJsonOrSecondValue(String suffix) throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(DETAIL + suffix, "AVRO"));
        this.assertFailure(17, INVALID);
    }

    @Test
    void reusesASharedExactReferenceWithinOneGraph() throws Exception {
        String parent = "{\"type\":\"record\",\"name\":\"fixture.Parent\",\"fields\":[{\"name\":\"leaf\",\"type\":\"fixture.Detail\"}]}";
        SchemaReference detailReference = new SchemaReference("fixture.Detail", "reference-detail", 1);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, "AVRO", new SchemaReference("fixture.Parent", "reference-parent", 1), detailReference));
        io.confluent.kafka.schemaregistry.client.rest.entities.Schema parentSchema = reference(parent);
        parentSchema.setReferences(List.of(detailReference));
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-parent", 1)).thenReturn(parentSchema);
        Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 1)).thenReturn(reference(DETAIL));

        Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(17).getField("detail").schema().getFullName()).isEqualTo("fixture.Detail");
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(1)).getVersion("reference-detail", 1);
    }

    @Test
    void oneInFlightLookupDoesNotBlockAnotherWriterId() throws Exception {
        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenAnswer(_ -> {
            lookupStarted.countDown();
            Assertions.assertThat(releaseLookup.await(15, TimeUnit.SECONDS)).isTrue();
            return root("\"long\"", "AVRO");
        });
        Mockito.when(this.schemaRegistryRestService.getId(18)).thenReturn(root("\"string\"", "AVRO"));

        try (ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Schema> inFlight = executorService.submit(() -> this.confluentWriterSchemaResolver.resolve(17));
            try {
                Assertions.assertThat(lookupStarted.await(5, TimeUnit.SECONDS)).isTrue();
                Future<Schema> unrelated = executorService.submit(() -> this.confluentWriterSchemaResolver.resolve(18));
                Assertions.assertThat(unrelated.get(5, TimeUnit.SECONDS).getType()).isEqualTo(Schema.Type.STRING);
            } finally {
                releaseLookup.countDown();
            }
            Assertions.assertThat(inFlight.get(5, TimeUnit.SECONDS).getType()).isEqualTo(Schema.Type.LONG);
        }
    }

    @Test
    void sharesOneRegistryLookupAcrossConcurrentMissesForTheSameWriterId() throws Exception {
        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenAnswer(_ -> {
            lookupStarted.countDown();
            Assertions.assertThat(releaseLookup.await(15, TimeUnit.SECONDS)).isTrue();
            return root("\"long\"", "AVRO");
        });

        List<CompletableFuture<Schema>> resolvedSchemas = this.resolveConcurrently(17, lookupStarted, releaseLookup);

        Schema firstSchema = resolvedSchemas.getFirst().get(5, TimeUnit.SECONDS);
        Assertions.assertThat(firstSchema.getType()).isEqualTo(Schema.Type.LONG);
        for (CompletableFuture<Schema> resolvedSchema : resolvedSchemas) {
            Assertions.assertThat(resolvedSchema.get(5, TimeUnit.SECONDS)).isSameAs(firstSchema);
        }
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(1)).getId(17);
        Mockito.verifyNoMoreInteractions(this.schemaRegistryRestService);
    }

    @Test
    void givesEveryCallerOfASharedFailedLookupASanitizedFailureAndRetriesOnTheNextCall() throws Exception {
        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenAnswer(_ -> {
            lookupStarted.countDown();
            Assertions.assertThat(releaseLookup.await(15, TimeUnit.SECONDS)).isTrue();
            throw new IOException(PRIVATE_MARKER);
        }).thenReturn(root("\"long\"", "AVRO"));

        List<CompletableFuture<Schema>> resolvedSchemas = this.resolveConcurrently(17, lookupStarted, releaseLookup);

        for (CompletableFuture<Schema> resolvedSchema : resolvedSchemas) {
            Assertions.assertThat(resolvedSchema).failsWithin(5, TimeUnit.SECONDS);
            assertSanitizedFailure(resolvedSchema.exceptionNow(), UNRESOLVED);
        }
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(1)).getId(17);
        Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(17).getType()).isEqualTo(Schema.Type.LONG);
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(2)).getId(17);
    }

    @Test
    void suppressesAvroAndRegistryDiagnosticsForTheWholeLoadOnTheLoadingThread() throws Exception {
        Logger schemaLogger = LoggerFactory.getLogger(Schema.class);
        Logger registryLogger = LoggerFactory.getLogger(RestService.class);
        LoggerContext loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
        WebhookEnvelopeDiagnostics webhookEnvelopeDiagnostics = new WebhookEnvelopeDiagnostics();
        webhookEnvelopeDiagnostics.start();
        loggerContext.addTurboFilter(webhookEnvelopeDiagnostics);
        try {
            List<Boolean> diagnosticsEnabledDuringLoad = new CopyOnWriteArrayList<>();
            Mockito.when(this.schemaRegistryRestService.getId(17)).thenAnswer(_ -> {
                diagnosticsEnabledDuringLoad.add(schemaLogger.isWarnEnabled() || registryLogger.isWarnEnabled());
                return root(RECORD, "AVRO", new SchemaReference("fixture.Detail", "reference-detail", 2));
            });
            Mockito.when(this.schemaRegistryRestService.getVersion("reference-detail", 2)).thenAnswer(_ -> {
                diagnosticsEnabledDuringLoad.add(schemaLogger.isWarnEnabled() || registryLogger.isWarnEnabled());
                return reference(DETAIL);
            });

            Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(17).getFullName()).isEqualTo("fixture.Root");

            Assertions.assertThat(diagnosticsEnabledDuringLoad).containsExactly(false, false);
            Assertions.assertThat(schemaLogger.isWarnEnabled()).isTrue();
            Assertions.assertThat(registryLogger.isWarnEnabled()).isTrue();
        } finally {
            loggerContext.getTurboFilterList().remove(webhookEnvelopeDiagnostics);
        }
    }

    @Test
    void boundsTheCacheAt1024WriterIds() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(Mockito.anyInt())).thenReturn(root("\"string\"", "AVRO"));
        for (int pass = 0; pass < 2; pass++) {
            for (int writerSchemaId = 1; writerSchemaId <= MAXIMUM_CACHED_SCHEMAS; writerSchemaId++) {
                Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(writerSchemaId).getType()).isEqualTo(Schema.Type.STRING);
            }
        }
        for (int writerSchemaId = 1; writerSchemaId <= MAXIMUM_CACHED_SCHEMAS; writerSchemaId++) {
            Mockito.verify(this.schemaRegistryRestService, Mockito.times(1)).getId(writerSchemaId);
        }

        for (int pass = 0; pass < 2; pass++) {
            for (int writerSchemaId = 1; writerSchemaId <= MAXIMUM_CACHED_SCHEMAS + 1; writerSchemaId++) {
                Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(writerSchemaId).getType()).isEqualTo(Schema.Type.STRING);
            }
        }
        Mockito.verify(this.schemaRegistryRestService, Mockito.atLeast(MAXIMUM_CACHED_SCHEMAS + 2)).getId(Mockito.anyInt());
    }

    @Test
    void rejectsALatestVersionReferenceWithoutRequestingAVersion() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(17)).thenReturn(root(RECORD, "AVRO", new SchemaReference("fixture.Detail", "reference-detail", -1)));

        this.assertFailure(17, INVALID);
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(1)).getId(17);
        Mockito.verify(this.schemaRegistryRestService, Mockito.never()).getVersion(Mockito.anyString(), Mockito.anyInt());
        Mockito.verifyNoMoreInteractions(this.schemaRegistryRestService);
    }

    // Releases the blocked lookup only after every further caller waits, either on the shared load or on its own registry lookup.
    private List<CompletableFuture<Schema>> resolveConcurrently(int writerSchemaId, CountDownLatch lookupStarted, CountDownLatch releaseLookup) throws InterruptedException {
        List<CompletableFuture<Schema>> resolvedSchemas = new ArrayList<>();
        List<Thread> waitingCallers = new ArrayList<>();
        try {
            this.startResolving(writerSchemaId, resolvedSchemas);
            Assertions.assertThat(lookupStarted.await(5, TimeUnit.SECONDS)).isTrue();
            for (int caller = 0; caller < CONCURRENT_CALLERS; caller++) {
                waitingCallers.add(this.startResolving(writerSchemaId, resolvedSchemas));
            }
            for (Thread waitingCaller : waitingCallers) {
                awaitWaiting(waitingCaller);
            }
        } finally {
            releaseLookup.countDown();
        }
        return resolvedSchemas;
    }

    private Thread startResolving(int writerSchemaId, List<CompletableFuture<Schema>> resolvedSchemas) {
        CompletableFuture<Schema> resolvedSchema = new CompletableFuture<>();
        resolvedSchemas.add(resolvedSchema);
        return Thread.ofPlatform().daemon().start(() -> {
            try {
                resolvedSchema.complete(this.confluentWriterSchemaResolver.resolve(writerSchemaId));
            } catch (Throwable throwable) {
                resolvedSchema.completeExceptionally(throwable);
            }
        });
    }

    private static void awaitWaiting(Thread thread) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(5);
        while (!WAITING_STATES.contains(thread.getState())) {
            Assertions.assertThat(Instant.now()).as("caller waits for the writer schema").isBefore(deadline);
            Thread.sleep(5L);
        }
    }

    private void assertReadsCurrentValue(int writerSchemaId, byte... suffixBytes) throws IOException {
        WebhookEnvelopeCodec webhookEnvelopeCodec = new WebhookEnvelopeCodec(this.confluentWriterSchemaResolver);
        ConfluentAvroValueReader confluentAvroValueReader = new ConfluentAvroValueReader(webhookEnvelopeCodec, this.confluentWriterSchemaResolver);
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(writerSchemaId, WebhookEnvelopeFixtures.currentDatumWith(suffixBytes));
        WebhookEvent expectedWebhookEvent = WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);
        Assertions.assertThat(confluentAvroValueReader.readWebhookEvent(valueBytes)).isEqualTo(expectedWebhookEvent);
    }

    private static void assertContext(Schema schema, String fullName, String fieldName) {
        Assertions.assertThat(schema.getFullName()).isEqualTo(fullName);
        Assertions.assertThat(schema.getFields()).extracting(Schema.Field::name).containsExactly(fieldName);
        Assertions.assertThat(schema.getField(fieldName).schema().getType()).isEqualTo(Schema.Type.BOOLEAN);
    }

    private void assertFailure(int writerSchemaId, String message) {
        assertSanitizedFailure(Assertions.catchThrowable(() -> this.confluentWriterSchemaResolver.resolve(writerSchemaId)), message);
    }

    private static void assertSanitizedFailure(Throwable throwable, String message) {
        Assertions.assertThat(throwable)
                .isExactlyInstanceOf(InvalidWebhookEnvelopeException.class)
                .hasMessage(message)
                .hasNoCause()
                .satisfies(exception -> {
                    Assertions.assertThat(exception.toString()).doesNotContain(PRIVATE_MARKER);
                    Assertions.assertThat(exception.getSuppressed()).isEmpty();
                });
    }

    private static SchemaString root(String schemaJson, String schemaType, SchemaReference... schemaReferences) {
        SchemaString schemaString = new SchemaString();
        schemaString.setSchemaString(schemaJson);
        schemaString.setSchemaType(schemaType);
        schemaString.setReferences(List.of(schemaReferences));
        return schemaString;
    }

    private static io.confluent.kafka.schemaregistry.client.rest.entities.Schema reference(String schemaJson) {
        io.confluent.kafka.schemaregistry.client.rest.entities.Schema referencedSchema = new io.confluent.kafka.schemaregistry.client.rest.entities.Schema("fixture-reference", 1, 17);
        referencedSchema.setSchema(schemaJson);
        referencedSchema.setSchemaType("AVRO");
        referencedSchema.setReferences(List.of());
        return referencedSchema;
    }
}
