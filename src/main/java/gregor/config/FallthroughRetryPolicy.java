package gregor.config;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.retry.RetryDecision;
import com.datastax.oss.driver.api.core.retry.RetryPolicy;
import com.datastax.oss.driver.api.core.retry.RetryVerdict;
import com.datastax.oss.driver.api.core.servererrors.CoordinatorException;
import com.datastax.oss.driver.api.core.servererrors.WriteType;
import com.datastax.oss.driver.api.core.session.Request;
import org.jspecify.annotations.NonNull;

public final class FallthroughRetryPolicy implements RetryPolicy {

    private static final RetryVerdict RETHROW = () -> RetryDecision.RETHROW;

    // The driver creates the policy for each configured profile.
    public FallthroughRetryPolicy(DriverContext ignoredDriverContext, String ignoredProfileName) {
    }

    @Override
    public RetryVerdict onReadTimeoutVerdict(@NonNull Request request, @NonNull ConsistencyLevel consistencyLevel, int blockFor, int received, boolean dataPresent, int retries) {
        return RETHROW;
    }

    @Override
    public RetryVerdict onWriteTimeoutVerdict(@NonNull Request request, @NonNull ConsistencyLevel consistencyLevel, @NonNull WriteType writeType, int blockFor, int received, int retries) {
        return RETHROW;
    }

    @Override
    public RetryVerdict onUnavailableVerdict(@NonNull Request request, @NonNull ConsistencyLevel consistencyLevel, int required, int alive, int retries) {
        return RETHROW;
    }

    @Override
    public RetryVerdict onRequestAbortedVerdict(@NonNull Request request, @NonNull Throwable throwable, int retries) {
        return RETHROW;
    }

    @Override
    public RetryVerdict onErrorResponseVerdict(@NonNull Request request, @NonNull CoordinatorException coordinatorException, int retries) {
        return RETHROW;
    }

    // The interface still requires the legacy callbacks. Do not delegate to them.
    @Deprecated
    @Override
    public RetryDecision onReadTimeout(@NonNull Request request, @NonNull ConsistencyLevel consistencyLevel, int blockFor, int received, boolean dataPresent, int retries) {
        return RetryDecision.RETHROW;
    }

    @Deprecated
    @Override
    public RetryDecision onWriteTimeout(@NonNull Request request, @NonNull ConsistencyLevel consistencyLevel, @NonNull WriteType writeType, int blockFor, int received, int retries) {
        return RetryDecision.RETHROW;
    }

    @Deprecated
    @Override
    public RetryDecision onUnavailable(@NonNull Request request, @NonNull ConsistencyLevel consistencyLevel, int required, int alive, int retries) {
        return RetryDecision.RETHROW;
    }

    @Deprecated
    @Override
    public RetryDecision onRequestAborted(@NonNull Request request, @NonNull Throwable throwable, int retries) {
        return RetryDecision.RETHROW;
    }

    @Deprecated
    @Override
    public RetryDecision onErrorResponse(@NonNull Request request, @NonNull CoordinatorException coordinatorException, int retries) {
        return RetryDecision.RETHROW;
    }

    @Override
    public void close() {
    }
}
