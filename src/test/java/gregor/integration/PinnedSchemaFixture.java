package gregor.integration;

import gregor.avro.WebhookEnvelopeFixtures;
import org.apache.avro.generic.GenericRecord;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

record PinnedSchemaFixture(int writerSchemaId, String referenceSubject) {

    static PinnedSchemaFixture register() throws Exception {
        String suffix = UUID.randomUUID().toString();
        String parentSubject = "gregor-it-parent-" + suffix;
        String leafSubject = "gregor-it-leaf-" + suffix;
        String leafV1 = "{\"type\":\"record\",\"name\":\"fixture.Leaf\",\"fields\":[{\"name\":\"verified\",\"type\":\"boolean\"}]}";
        String leafV2 = """
                        {"type":"record","name":"fixture.Leaf","fields":[
                            {"name":"verified","type":"boolean"},{"name":"marker","type":"long","default":0}
                        ]}
                        """;
        String parentV1 = "{\"type\":\"record\",\"name\":\"fixture.Parent\",\"fields\":[{\"name\":\"leaf\",\"type\":\"fixture.Leaf\"}]}";
        String parentV2 = """
                          {"type":"record","name":"fixture.Parent","fields":[
                              {"name":"leaf","type":"fixture.Leaf"},{"name":"tag","type":"string","default":""}
                          ]}
                          """;
        DeadLetterTestRecords.register(leafSubject, leafV1, List.of());
        DeadLetterTestRecords.register(parentSubject, parentV1, List.of(reference("fixture.Leaf", leafSubject, 1)));
        String root = WebhookEnvelopeFixtures.phaseOneSchemaJsonWith("{\"name\":\"writerContext\",\"type\":\"fixture.Parent\"}");
        int writerSchemaId = DeadLetterTestRecords.register("gregor-it-root-" + suffix, root, List.of(reference("fixture.Parent", parentSubject, 1)));
        DeadLetterTestRecords.register(leafSubject, leafV2, List.of());
        DeadLetterTestRecords.register(parentSubject, parentV2, List.of(reference("fixture.Leaf", leafSubject, 2)));
        return new PinnedSchemaFixture(writerSchemaId, parentSubject);
    }

    byte[] datum(String eventId) throws Exception {
        GenericRecord genericRecord = WebhookEnvelopeFixtures.phaseOneEvent(WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA, eventId);
        byte[] bareDatumBytes = WebhookEnvelopeFixtures.writeDatum(genericRecord);
        byte[] datumBytes = Arrays.copyOf(bareDatumBytes, bareDatumBytes.length + 1);
        // The exact v1 reference graph consumes one boolean and no other bytes.
        datumBytes[datumBytes.length - 1] = 1;
        return datumBytes;
    }

    private static Map<String, Object> reference(String fullName, String subject, int version) {
        return Map.of("name", fullName, "subject", subject, "version", version);
    }
}
