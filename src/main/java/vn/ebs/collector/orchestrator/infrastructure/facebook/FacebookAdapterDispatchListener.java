package vn.ebs.collector.orchestrator.infrastructure.facebook;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import vn.ebs.collector.orchestrator.application.job.FacebookCompletionService;
import vn.ebs.collector.orchestrator.application.job.FacebookDispatchRequested;
import vn.ebs.collector.orchestrator.config.FacebookAdapterProperties;

@Component
public class FacebookAdapterDispatchListener {
    private static final Logger log = LoggerFactory.getLogger(FacebookAdapterDispatchListener.class);
    private final HttpClient client;
    private final URI executionEndpoint;
    private final FacebookCompletionService completion;

    public FacebookAdapterDispatchListener(FacebookAdapterProperties properties, FacebookCompletionService completion) {
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        this.executionEndpoint = URI.create(properties.baseUrl() + "/internal/v1/facebook/executions");
        this.completion = completion;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void dispatch(FacebookDispatchRequested event) {
        try {
            HttpRequest request = HttpRequest.newBuilder(executionEndpoint)
                    .timeout(Duration.ofMinutes(65))
                    .header("Content-Type", "application/json")
                    .header("X-Correlation-Id", event.correlationId())
                    .POST(HttpRequest.BodyPublishers.ofString(event.requestJson(), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IllegalStateException("Facebook Adapter returned HTTP " + response.statusCode() + ": " + response.body());
            }
            completion.complete(event, response.body());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            log.error("Facebook dispatch interrupted execution_id={}", event.executionId(), interrupted);
            completion.transportFailed(event, "Facebook dispatch interrupted");
        } catch (Exception failure) {
            log.error("Facebook dispatch failed execution_id={}", event.executionId(), failure);
            completion.transportFailed(event, failure.getMessage());
        }
    }
}
