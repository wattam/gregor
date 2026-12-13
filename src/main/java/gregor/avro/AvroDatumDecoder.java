package gregor.avro;

import gregor.exception.InvalidWebhookEnvelopeException;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

final class AvroDatumDecoder {

    <T extends SpecificRecord> T decodeDatum(Schema writerSchema, byte[] datumBytes, Class<T> recordClass, Schema readerSchema, String recordDescription) {
        boolean compatible;
        try {
            compatible = WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> isCompatible(writerSchema, readerSchema));
        } catch (RuntimeException | StackOverflowError exception) {
            throw new InvalidWebhookEnvelopeException(recordDescription + " writer schema is invalid");
        }
        if (!compatible) {
            throw new InvalidWebhookEnvelopeException(recordDescription + " writer schema is incompatible");
        }

        try {
            BinaryDecoder binaryDecoder = DecoderFactory.get().binaryDecoder(datumBytes, null);
            SpecificDatumReader<T> specificDatumReader = new SpecificDatumReader<>(writerSchema, readerSchema, SpecificData.getForClass(recordClass));
            T specificRecord = specificDatumReader.read(null, binaryDecoder);
            if (Objects.nonNull(specificRecord) && binaryDecoder.isEnd()) {
                return specificRecord;
            }
        } catch (IOException | RuntimeException | StackOverflowError exception) {
            throw new InvalidWebhookEnvelopeException(recordDescription + " datum is malformed");
        }
        throw new InvalidWebhookEnvelopeException(recordDescription + " datum is malformed");
    }

    private static boolean isCompatible(Schema writerSchema, Schema readerSchema) {
        if (!Objects.equals(writerSchema.getType(), Schema.Type.RECORD)
                || !Objects.equals(readerSchema.getFullName(), writerSchema.getFullName())
                || !Objects.equals(SchemaCompatibility.checkReaderWriterCompatibility(readerSchema, writerSchema).getType(), SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE)) {
            return false;
        }
        for (Schema.Field readerField : readerSchema.getFields()) {
            Schema.Field writerField = writerSchema.getField(readerField.name());
            if (Objects.isNull(writerField)) {
                continue;
            }
            List<Schema> readerBranches = branches(readerField.schema());
            for (Schema writerBranch : branches(writerField.schema())) {
                boolean matches = readerBranches
                        .stream()
                        .anyMatch(readerBranch -> Objects.equals(readerBranch.getType(), writerBranch.getType())
                                && (Objects.isNull(readerBranch.getLogicalType()) || Objects.nonNull(writerBranch.getLogicalType()) && Objects.equals(readerBranch.getLogicalType().getName(), writerBranch.getLogicalType().getName())));
                if (!matches) {
                    return false;
                }
            }
        }
        return true;
    }

    private static List<Schema> branches(Schema schema) {
        return Objects.equals(schema.getType(), Schema.Type.UNION) ? schema.getTypes() : List.of(schema);
    }
}
