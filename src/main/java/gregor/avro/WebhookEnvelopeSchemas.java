package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import org.apache.avro.ParseContext;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import tools.jackson.core.JsonParser;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.json.JsonFactory;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

@NoArgsConstructor
final class WebhookEnvelopeSchemas {

    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    static Schema.Parser parser(Map<String, Schema> referencedSchemas) {
        return new Schema.Parser(new EnvelopeParseContext(referencedSchemas));
    }

    static void requireSchemaJson(String schemaJson) {
        // Avro allows comments and trims non-JSON whitespace after the root value.
        try (JsonParser jsonParser = JSON_FACTORY.createParser(ObjectReadContext.empty(), schemaJson)) {
            if (Objects.isNull(jsonParser.nextToken()) || Objects.nonNull(jsonParser.skipChildren().nextToken())) {
                throw new SchemaParseException("Expected one Avro JSON schema");
            }
        }
    }

    static void mergeNamedDefinitions(Map<String, Schema> namedSchemas, Iterable<Schema> schemaRoots) {
        Set<Schema> visitedSchemas = Collections.newSetFromMap(new IdentityHashMap<>());
        Deque<Schema> pendingSchemas = new ArrayDeque<>();
        schemaRoots.forEach(pendingSchemas::push);
        while (!pendingSchemas.isEmpty()) {
            Schema schema = pendingSchemas.pop();
            if (!visitedSchemas.add(schema)) {
                continue;
            }
            switch (schema.getType()) {
                case RECORD -> {
                    mergeDefinition(namedSchemas, schema);
                    schema.getFields().forEach(field -> pendingSchemas.push(field.schema()));
                }
                case ENUM, FIXED -> mergeDefinition(namedSchemas, schema);
                case ARRAY -> pendingSchemas.push(schema.getElementType());
                case MAP -> pendingSchemas.push(schema.getValueType());
                case UNION -> pendingSchemas.addAll(schema.getTypes());
                default -> {
                }
            }
        }
    }

    static void mergeDefinition(Map<String, Schema> namedSchemas, Schema schema) {
        Schema existingSchema = namedSchemas.putIfAbsent(schema.getFullName(), schema);
        if (Objects.nonNull(existingSchema)) {
            requireSameDefinition(existingSchema, schema);
        }
    }

    private static void requireSameDefinition(Schema firstSchema, Schema secondSchema) {
        if (!Objects.equals(firstSchema, secondSchema) || hasMetadataMismatch(firstSchema, secondSchema)) {
            throw new SchemaParseException("Conflicting Avro named definitions");
        }
    }

    private static boolean hasMetadataMismatch(Schema firstSchema, Schema secondSchema) {
        // Avro compares JSON properties without depending on member order, but omits some named definition metadata.
        if (!Objects.equals(firstSchema.getDoc(), secondSchema.getDoc()) || !Objects.equals(firstSchema.getAliases(), secondSchema.getAliases())) {
            return true;
        }
        return switch (firstSchema.getType()) {
            case RECORD -> firstSchema.isError() != secondSchema.isError() || hasFieldMetadataMismatch(firstSchema.getFields(), secondSchema.getFields());
            case ENUM -> !Objects.equals(firstSchema.getEnumDefault(), secondSchema.getEnumDefault());
            default -> false;
        };
    }

    private static boolean hasFieldMetadataMismatch(List<Schema.Field> firstFields, List<Schema.Field> secondFields) {
        for (int index = 0; index < firstFields.size(); index++) {
            Schema.Field firstField = firstFields.get(index);
            Schema.Field secondField = secondFields.get(index);
            if (!Objects.equals(firstField.doc(), secondField.doc()) || !Objects.equals(firstField.aliases(), secondField.aliases())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isNamed(Schema schema) {
        return switch (schema.getType()) {
            case RECORD, ENUM, FIXED -> true;
            default -> false;
        };
    }

    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private static final class EnvelopeParseContext extends ParseContext {

        private final Map<String, Schema> referencedSchemas;

        @Override
        public Schema find(String name, String namespace) {
            if (Strings.CS.startsWith(name, ".") && StringUtils.indexOf(name, '.', 1) < 0) {
                Schema schema = super.find(name.substring(1), null);
                if (!isNamed(schema)) {
                    throw new SchemaParseException("Expected an empty-namespace Avro named type");
                }
                return schema;
            }
            return super.find(name, namespace);
        }

        @Override
        public Schema getNamedSchema(String fullName) {
            Schema schema = super.getNamedSchema(fullName);
            return Objects.isNull(schema) ? this.referencedSchemas.get(fullName) : schema;
        }

        @Override
        public void put(Schema schema) {
            // Check every declaration before Avro keeps only the first definition of a name.
            Schema existingSchema = super.getNamedSchema(schema.getFullName());
            if (Objects.isNull(existingSchema)) {
                super.put(schema);
            } else {
                requireSameDefinition(existingSchema, schema);
            }
        }

        @Override
        public void commit() {
            // Make references available to Avro's resolver without replacing the inline definitions.
            this.referencedSchemas.forEach((fullName, schema) -> {
                if (Objects.isNull(super.getNamedSchema(fullName))) {
                    super.put(schema);
                }
            });
            super.commit();
        }
    }
}
