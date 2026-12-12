package gregor.avro;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import gregor.exception.InvalidWebhookEnvelopeException;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import lombok.RequiredArgsConstructor;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

@Component
@RequiredArgsConstructor
public class ConfluentWriterSchemaResolver {

    private static final int MAXIMUM_CACHED_SCHEMAS = 1_024;

    private final ObjectProvider<RestService> restServices;
    private final AsyncCache<Integer, Schema> cachedSchemas = Caffeine.newBuilder().maximumSize(MAXIMUM_CACHED_SCHEMAS).executor(Runnable::run).buildAsync();

    public Schema resolve(int writerSchemaId) {
        CompletableFuture<Schema> loadingSchema = new CompletableFuture<>();
        CompletableFuture<Schema> cachedSchema = this.cachedSchemas.asMap().putIfAbsent(writerSchemaId, loadingSchema);
        if (Objects.isNull(cachedSchema)) {
            this.load(writerSchemaId, loadingSchema);
            cachedSchema = loadingSchema;
        }
        try {
            return cachedSchema.join();
        } catch (CompletionException exception) {
            if (exception.getCause() instanceof Error error) {
                throw error;
            }
            throw new InvalidWebhookEnvelopeException(exception.getCause().getMessage());
        }
    }

    private void load(int writerSchemaId, CompletableFuture<Schema> loadingSchema) {
        try {
            loadingSchema.complete(WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> this.resolveUncached(writerSchemaId)));
        } catch (RuntimeException | Error exception) {
            loadingSchema.completeExceptionally(exception);
        }
    }

    private Schema resolveUncached(int writerSchemaId) {
        try {
            RestService restService = this.restServices.getObject();
            SchemaString schemaString = restService.getId(writerSchemaId);
            return new ReferenceGraph(restService).parse(schemaString.getSchemaString(), schemaString.getSchemaType(), schemaString.getReferences()).schema();
        } catch (IOException | RestClientException | BeansException exception) {
            throw new InvalidWebhookEnvelopeException("Avro writer schema could not be resolved");
        } catch (RuntimeException | StackOverflowError exception) {
            throw new InvalidWebhookEnvelopeException("Avro writer schema is invalid");
        }
    }

    @RequiredArgsConstructor
    private static final class ReferenceGraph {

        private final RestService restService;
        private final Map<ReferenceVersion, ResolvedSchema> resolvedReferences = new HashMap<>();
        private final Set<ReferenceVersion> activeReferences = new HashSet<>();

        private ResolvedSchema parse(String schemaJson, String schemaType, List<SchemaReference> schemaReferences) throws IOException, RestClientException {
            if (Objects.nonNull(schemaType) && !Objects.equals(schemaType, "AVRO")) {
                throw new SchemaParseException("Expected Avro schema type");
            }
            WebhookEnvelopeSchemas.requireSchemaJson(schemaJson);

            Map<String, Schema> namedSchemas = new HashMap<>();
            if (Objects.nonNull(schemaReferences)) {
                for (SchemaReference schemaReference : schemaReferences) {
                    ResolvedSchema resolvedSchema = this.resolve(schemaReference);
                    if (!resolvedSchema.namedSchemas().containsKey(schemaReference.getName())) {
                        throw new SchemaParseException("Avro named reference does not resolve its name");
                    }
                    resolvedSchema.namedSchemas().values().forEach(schema -> WebhookEnvelopeSchemas.mergeDefinition(namedSchemas, schema));
                }
            }

            Schema.Parser parser = WebhookEnvelopeSchemas.parser(namedSchemas);
            Schema schema = parser.parse(schemaJson);
            WebhookEnvelopeSchemas.mergeNamedDefinitions(namedSchemas, parser.getTypes().values());
            return new ResolvedSchema(schema, namedSchemas);
        }

        private ResolvedSchema resolve(SchemaReference schemaReference) throws IOException, RestClientException {
            String subject = schemaReference.getSubject();
            Integer version = schemaReference.getVersion();
            if (StringUtils.isBlank(schemaReference.getName()) || StringUtils.isBlank(subject) || Objects.isNull(version) || version <= 0) {
                throw new SchemaParseException("Avro named reference metadata is invalid");
            }
            ReferenceVersion referenceVersion = new ReferenceVersion(subject, version);
            ResolvedSchema resolvedSchema = this.resolvedReferences.get(referenceVersion);
            if (Objects.nonNull(resolvedSchema)) {
                return resolvedSchema;
            }
            if (!this.activeReferences.add(referenceVersion)) {
                throw new SchemaParseException("Avro named reference is cyclic");
            }
            try {
                io.confluent.kafka.schemaregistry.client.rest.entities.Schema registeredSchema = this.restService.getVersion(subject, version);
                resolvedSchema = this.parse(registeredSchema.getSchema(), registeredSchema.getSchemaType(), registeredSchema.getReferences());
                this.resolvedReferences.put(referenceVersion, resolvedSchema);
                return resolvedSchema;
            } finally {
                this.activeReferences.remove(referenceVersion);
            }
        }
    }

    private record ReferenceVersion(String subject, int version) {}

    private record ResolvedSchema(Schema schema, Map<String, Schema> namedSchemas) {}
}
