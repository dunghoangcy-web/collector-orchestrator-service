package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.ApiOperationRepository;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.operation.ApiOperation;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
public class TriggerCrawlJobService {

    private static final String OPERATION_TYPE = "TRIGGER_CRAWL_JOB";

    private final SourceRepository sourceRepository;
    private final CrawlJobRepository crawlJobRepository;
    private final ApiOperationRepository apiOperationRepository;
    private final OrchestratorProperties properties;
    private final ObjectMapper objectMapper;

    public TriggerCrawlJobService(SourceRepository sourceRepository,
                                   CrawlJobRepository crawlJobRepository,
                                   ApiOperationRepository apiOperationRepository,
                                   OrchestratorProperties properties,
                                   ObjectMapper objectMapper) {
        this.sourceRepository = sourceRepository;
        this.crawlJobRepository = crawlJobRepository;
        this.apiOperationRepository = apiOperationRepository;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public TriggerResult trigger(TriggerCrawlJobCommand command) {
        String fingerprint = fingerprint(command);
        Optional<ApiOperation> existing = apiOperationRepository.find(OPERATION_TYPE, command.idempotencyKey());
        if (existing.isPresent()) {
            ApiOperation operation = existing.get();
            if (!operation.requestFingerprint().equals(fingerprint)) {
                throw new OrchestratorException(OrchestratorErrorCode.IDEMPOTENCY_KEY_REUSED,
                        "Idempotency-Key này đã dùng cho 1 request khác nội dung");
            }
            return readJson(operation.responseJson(), TriggerResult.class);
        }

        List<TriggeredJob> triggered = new ArrayList<>();
        for (UUID sourceId : command.sourceIds()) {
            Source source = sourceRepository.findById(sourceId)
                    .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND,
                            "Không tìm thấy source " + sourceId));
            if (source.status() != SourceStatus.ACTIVE) {
                throw new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_DISPATCHABLE,
                        "Source " + sourceId + " đang ở trạng thái " + source.status()
                                + " — chỉ source ACTIVE mới trigger được crawl job",
                        Map.of("source_id", sourceId.toString(), "status", source.status().name()));
            }
            CrawlJob draft = buildDraft(source, command);
            CrawlJob inserted = crawlJobRepository.insert(draft);
            triggered.add(new TriggeredJob(inserted.jobId(), sourceId, inserted.status()));
        }

        TriggerResult result = new TriggerResult(UUID.randomUUID(), triggered);
        apiOperationRepository.insert(new ApiOperation(
                null, OPERATION_TYPE, command.idempotencyKey(), command.correlationId(),
                fingerprint, ApiOperation.STATUS_SUCCEEDED, writeJson(result), null));
        return result;
    }

    private CrawlJob buildDraft(Source source, TriggerCrawlJobCommand command) {
        CollectorRoute route = routeFor(source.sourceType());
        return new CrawlJob(
                null,
                source.id(),
                CrawlJobType.MANUAL,
                route,
                command.mode() != null ? command.mode() : CrawlJobMode.INCREMENTAL,
                CrawlJobStatus.QUEUED,
                command.priority() != null ? command.priority() : source.defaultPriority(),
                command.maxItems(),
                command.windowStart(),
                command.windowEnd(),
                command.deadlineSeconds() != null ? command.deadlineSeconds() : properties.defaultDeadlineSeconds(),
                command.correlationId(),
                command.requestedBy(),
                0,
                properties.defaultMaxAttempts(),
                0,
                Instant.now(),
                0, 0, 0, 0, 0,
                null, null,
                Instant.now(), null, null, null, null);
    }

    private CollectorRoute routeFor(SourceType sourceType) {
        return switch (sourceType) {
            case NEWSPAPER, NEWS_SITE -> CollectorRoute.CRAWLER_NEWS;
            case SOCIAL_MEDIA -> CollectorRoute.FACEBOOK_ADAPTER;
            case OTHER -> CollectorRoute.SPECIALIZED;
        };
    }

    private String fingerprint(TriggerCrawlJobCommand command) {
        String canonical = command.sourceIds().stream().map(UUID::toString).sorted()
                .collect(Collectors.joining(","))
                + "|" + command.mode()
                + "|" + command.maxItems()
                + "|" + command.priority()
                + "|" + command.windowStart()
                + "|" + command.windowEnd()
                + "|" + command.deadlineSeconds();
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private <T> T readJson(String json, Class<T> type) {
        try {
            return objectMapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
