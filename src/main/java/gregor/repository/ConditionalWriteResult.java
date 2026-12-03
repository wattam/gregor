package gregor.repository;

import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;

import java.util.Objects;

record ConditionalWriteResult(int appliedIndex, Row firstRow, boolean applied) {

    static ConditionalWriteResult read(ResultSet resultSet) {
        ColumnDefinitions columnDefinitions = resultSet.getColumnDefinitions();
        int appliedIndex = columnDefinitions.firstIndexOf("[applied]");
        if (appliedIndex < 0 || !Objects.equals(columnDefinitions.get(appliedIndex).getType(), DataTypes.BOOLEAN)) {
            throw new IllegalStateException("Conditional write result has no boolean [applied] column");
        }
        Row firstRow = resultSet.one();
        if (Objects.isNull(firstRow) || firstRow.isNull(appliedIndex)) {
            throw new IllegalStateException("Conditional write result has no first [applied] value");
        }
        return new ConditionalWriteResult(appliedIndex, firstRow, firstRow.getBoolean(appliedIndex));
    }
}
