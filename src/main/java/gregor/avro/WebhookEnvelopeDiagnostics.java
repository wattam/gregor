package gregor.avro;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.commons.lang3.Strings;
import org.slf4j.MDC;
import org.slf4j.Marker;

import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

public final class WebhookEnvelopeDiagnostics extends TurboFilter {

    private static final Set<String> AVRO_SCHEMA_LOGGER_NAMES = Set.of(Schema.class.getName(), LogicalTypes.class.getName(), SchemaCompatibility.class.getName());
    private static final String AVRO_SCHEMA_LOGGING_SUPPRESSED_MDC_KEY = "gregor.avro.schemaLoggingSuppressed";
    private static final String SUPPRESSED_MDC_VALUE = "true";

    static <T> T withoutAvroSchemaLogging(Supplier<T> supplier) {
        String previousMdcValue = MDC.get(AVRO_SCHEMA_LOGGING_SUPPRESSED_MDC_KEY);
        MDC.put(AVRO_SCHEMA_LOGGING_SUPPRESSED_MDC_KEY, SUPPRESSED_MDC_VALUE);
        try {
            return supplier.get();
        } finally {
            if (Objects.isNull(previousMdcValue)) {
                MDC.remove(AVRO_SCHEMA_LOGGING_SUPPRESSED_MDC_KEY);
            } else {
                MDC.put(AVRO_SCHEMA_LOGGING_SUPPRESSED_MDC_KEY, previousMdcValue);
            }
        }
    }

    @Override
    public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] arguments, Throwable throwable) {
        String loggerName = logger.getName();
        boolean suppressedLogger = AVRO_SCHEMA_LOGGER_NAMES.contains(loggerName) || Strings.CS.startsWith(loggerName, "io.confluent.kafka.schemaregistry.") || Strings.CS.startsWith(loggerName, "io.confluent.kafka.serializers.");
        return suppressedLogger && Objects.equals(SUPPRESSED_MDC_VALUE, MDC.get(AVRO_SCHEMA_LOGGING_SUPPRESSED_MDC_KEY)) ? FilterReply.DENY : FilterReply.NEUTRAL;
    }
}
