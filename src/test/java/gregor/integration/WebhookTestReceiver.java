package gregor.integration;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
final class WebhookTestReceiver implements AutoCloseable {

    private final String host;
    private final HttpServer httpServer;
    private final ExecutorService executorService;
    private final Responder defaultResponder;
    private final List<String> webhookIds = new CopyOnWriteArrayList<>();
    private volatile Responder responder;

    static WebhookTestReceiver start(int httpStatus) {
        return start(_ -> httpStatus);
    }

    static WebhookTestReceiver start(Responder defaultResponder) {
        return start("localhost", defaultResponder);
    }

    static WebhookTestReceiver start(String host, Responder defaultResponder) {
        try {
            HttpServer httpServer = HttpServer.create(new InetSocketAddress(host, 0), 0);
            ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor();
            WebhookTestReceiver webhookTestReceiver = new WebhookTestReceiver(host, httpServer, executorService, defaultResponder);
            webhookTestReceiver.responder = defaultResponder;
            httpServer.createContext("/webhook", webhookTestReceiver::handle);
            httpServer.setExecutor(executorService);
            httpServer.start();
            return webhookTestReceiver;
        } catch (IOException exception) {
            throw new IllegalStateException("Could not start webhook test receiver", exception);
        }
    }

    String uri() {
        return "http://" + this.host + ":" + this.httpServer.getAddress().getPort() + "/webhook";
    }

    void respondWith(Responder responder) {
        this.responder = responder;
    }

    void reset() {
        this.webhookIds.clear();
        this.responder = this.defaultResponder;
    }

    int count(String webhookId) {
        return (int) this.webhookIds.stream().filter(receivedWebhookId -> Objects.equals(webhookId, receivedWebhookId)).count();
    }

    void awaitRequests(String webhookId, int expectedCount) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(30);
        while (Instant.now().isBefore(deadline)) {
            if (this.count(webhookId) >= expectedCount) {
                return;
            }
            Thread.sleep(25L);
        }
        throw new AssertionError("Expected " + expectedCount + " requests for event " + webhookId);
    }

    private void handle(HttpExchange httpExchange) throws IOException {
        httpExchange.getRequestBody().readAllBytes();
        String webhookId = httpExchange.getRequestHeaders().getFirst("webhook-id");
        this.webhookIds.add(webhookId);
        try (httpExchange) {
            httpExchange.sendResponseHeaders(this.responder.respond(webhookId), -1L);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        this.httpServer.stop(0);
        this.executorService.shutdownNow();
    }

    @FunctionalInterface
    interface Responder {

        int respond(String webhookId) throws InterruptedException;
    }
}
