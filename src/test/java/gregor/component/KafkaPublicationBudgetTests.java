package gregor.component;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class KafkaPublicationBudgetTests {

    @ParameterizedTest
    @CsvSource({"-2147483648, false", "-1, false", "0, false", "1, true", "1049471, true", "1049472, false", "2147483647, false"})
    void reservesFramingAndRecordOverheadForEachPositiveDatum(int datumSize, boolean fits) {
        Assertions.assertThat(KafkaPublicationBudget.KAFKA_REQUEST_BYTES).isEqualTo(1_049_600);
        Assertions.assertThat(KafkaPublicationBudget.fitsKafka(datumSize)).isEqualTo(fits);
    }
}
