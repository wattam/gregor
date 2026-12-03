package gregor.avro;

import gregor.exception.InvalidWebhookEnvelopeException;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.apache.commons.lang3.StringUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class ConfluentWriterSchemaResolverTests {

    private static final String UNRESOLVED = "Avro writer schema could not be resolved";
    private static final String INVALID = "Avro writer schema is invalid";
    private static final String RECORD = "{\"type\":\"record\",\"name\":\"fixture.Root\",\"fields\":[{\"name\":\"detail\",\"type\":\"fixture.Detail\"}]}";
    private static final String DETAIL = "{\"type\":\"record\",\"name\":\"fixture.Detail\",\"fields\":[{\"name\":\"verified\",\"type\":\"boolean\"}]}";
    private static final String PRIVATE_MARKER = "private-schema-body";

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
    void evictsTheLeastRecentlyUsedSchemaAbove1024Entries() throws Exception {
        Mockito.when(this.schemaRegistryRestService.getId(Mockito.anyInt())).thenReturn(root("\"string\"", "AVRO"));
        for (int writerSchemaId = 1; writerSchemaId <= 1024; writerSchemaId++) {
            Assertions.assertThat(this.confluentWriterSchemaResolver.resolve(writerSchemaId).getType()).isEqualTo(Schema.Type.STRING);
        }
        this.confluentWriterSchemaResolver.resolve(1);
        this.confluentWriterSchemaResolver.resolve(1025);
        this.confluentWriterSchemaResolver.resolve(1);
        this.confluentWriterSchemaResolver.resolve(2);

        Mockito.verify(this.schemaRegistryRestService, Mockito.times(1)).getId(1);
        Mockito.verify(this.schemaRegistryRestService, Mockito.times(2)).getId(2);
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
        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class)
                .isThrownBy(() -> this.confluentWriterSchemaResolver.resolve(writerSchemaId))
                .withMessage(message)
                .withNoCause()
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
