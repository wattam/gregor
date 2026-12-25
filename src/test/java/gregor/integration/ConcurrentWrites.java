package gregor.integration;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.assertj.core.api.Assertions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class ConcurrentWrites {

    static void overlap(Runnable... writes) throws Exception {
        CountDownLatch ready = new CountDownLatch(writes.length);
        CountDownLatch start = new CountDownLatch(1);
        @SuppressWarnings("resource")
        ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor();
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (Runnable write : writes) {
                futures.add(executorService.submit(gated(write, ready, start)));
            }
            try {
                Assertions.assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            } finally {
                start.countDown();
            }
            for (Future<?> future : futures) {
                future.get(20, TimeUnit.SECONDS);
            }
        } finally {
            // Unlike close(), shutdownNow() does not wait for a write that outlives its deadline.
            executorService.shutdownNow();
        }
    }

    private static Runnable gated(Runnable write, CountDownLatch ready, CountDownLatch start) {
        return () -> {
            ready.countDown();
            try {
                Assertions.assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted before concurrent write", exception);
            }
            write.run();
        };
    }
}
