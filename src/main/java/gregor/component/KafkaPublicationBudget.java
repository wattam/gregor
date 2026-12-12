package gregor.component;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class KafkaPublicationBudget {

    public static final int KAFKA_REQUEST_BYTES = 1_049_600;

    private static final int BATCH_BYTES = 61;
    private static final int RECORD_BOUND_BYTES = 21;
    private static final int SERIALIZED_KEY_BYTES = 36;
    private static final int KEY_LENGTH_BYTES = 1;
    private static final int VALUE_LENGTH_BYTES = 4;
    private static final int EMPTY_HEADER_COUNT_BYTES = 1;
    private static final int CONFLUENT_PREFIX_BYTES = 5;
    private static final int KAFKA_OVERHEAD_BYTES = BATCH_BYTES + RECORD_BOUND_BYTES + SERIALIZED_KEY_BYTES + KEY_LENGTH_BYTES + VALUE_LENGTH_BYTES + EMPTY_HEADER_COUNT_BYTES + CONFLUENT_PREFIX_BYTES;

    public static boolean fitsKafka(int datumSize) {
        return datumSize > 0 && datumSize <= KAFKA_REQUEST_BYTES - KAFKA_OVERHEAD_BYTES;
    }
}
