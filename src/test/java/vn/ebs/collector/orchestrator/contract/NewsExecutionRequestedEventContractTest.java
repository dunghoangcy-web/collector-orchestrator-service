package vn.ebs.collector.orchestrator.contract;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.junit.jupiter.api.Test;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionMode;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionRequest;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionRequestedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.SourceSnapshot;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validates the exact bytes we would publish to Kafka against the real schema file in
 * contracts/json-schema — not a hand-copied expectation, the actual contract crawler-service binds to.
 */
class NewsExecutionRequestedEventContractTest {

    private static final Path CONTRACTS_ROOT = Path.of("..", "..", "contracts", "json-schema").normalize();

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
            .setSerializationInclusion(JsonInclude.Include.NON_NULL);

    @Test
    void producedEventMatchesTheRealSchema() throws IOException {
        NewsExecutionRequestedEvent event = NewsExecutionRequestedEvent.of(sampleRequest());
        JsonNode node = objectMapper.readTree(objectMapper.writeValueAsString(event));

        Set<ValidationMessage> errors = loadSchema("news-execution-requested-event.schema.json").validate(node);

        assertThat(errors).as("Schema validation errors: %s", errors).isEmpty();
        assertThat(node.get("event_type").asText()).isEqualTo("collector.news.execution.requested");
        assertThat(node.get("producer").asText()).isEqualTo("collector-orchestrator-service");
    }

    @Test
    void payloadAloneMatchesTheRequestSchema() throws IOException {
        NewsExecutionRequest request = sampleRequest();
        JsonNode node = objectMapper.readTree(objectMapper.writeValueAsString(request));

        Set<ValidationMessage> errors = loadSchema("news-execution-request.schema.json").validate(node);

        assertThat(errors).as("Schema validation errors: %s", errors).isEmpty();
    }

    @Test
    void unknownFieldNameFailsAdditionalPropertiesFalse() throws IOException {
        NewsExecutionRequestedEvent event = NewsExecutionRequestedEvent.of(sampleRequest());
        ObjectNode node = (ObjectNode) objectMapper.readTree(objectMapper.writeValueAsString(event));
        ObjectNode payload = (ObjectNode) node.get("payload");
        payload.set("correlation_id_typo", payload.remove("correlation_id"));

        Set<ValidationMessage> errors = loadSchema("news-execution-requested-event.schema.json").validate(node);

        assertThat(errors).isNotEmpty();
    }

    private NewsExecutionRequest sampleRequest() {
        SourceSnapshot source = new SourceSnapshot(
                UUID.randomUUID(), "https://example.com", List.of("example.com"), true, false);
        return new NewsExecutionRequest(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "corr-" + UUID.randomUUID(),
                source, UUID.randomUUID(), 1, ExecutionMode.INCREMENTAL, 20,
                null, null, null, Instant.now().plusSeconds(900), 5);
    }

    private JsonSchema loadSchema(String fileName) throws IOException {
        Path path = CONTRACTS_ROOT.resolve(fileName);
        String schemaJson = Files.readString(path);
        JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
        return factory.getSchema(schemaJson);
    }
}
