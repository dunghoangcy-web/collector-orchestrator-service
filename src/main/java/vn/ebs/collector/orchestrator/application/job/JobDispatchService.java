package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.context.ApplicationEventPublisher;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.application.port.out.OutboxRepository;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionRequest;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionRequestedEvent;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.domain.outbox.OutboxEvent;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import vn.ebs.collector.orchestrator.sourceaccess.application.AccessAllocationService;
import vn.ebs.collector.orchestrator.sourceaccess.application.AllocationOutcome;
import vn.ebs.collector.orchestrator.sourceaccess.application.AllocationRequest;
import vn.ebs.collector.orchestrator.sourceaccess.application.SourceAccessRequirementResolver;

@Service
public class JobDispatchService {

    private static final Logger log = LoggerFactory.getLogger(JobDispatchService.class);
    private static final Duration NO_PROFILE_DEFER = Duration.ofSeconds(30);
    private static final Duration UNIMPLEMENTED_ROUTE_DEFER = Duration.ofMinutes(30);
    /** How stale a DISPATCHED job with no matching attempt row must be before the sweep treats it
     *  as orphaned (crash between claiming and inserting the attempt) — well above any plausible
     *  single dispatch-batch transaction duration, short enough to catch real crashes promptly. */
    private static final Duration ORPHAN_DISPATCH_THRESHOLD = Duration.ofMinutes(5);

    private final CrawlJobRepository crawlJobRepository;
    private final JobAttemptRepository jobAttemptRepository;
    private final SourceRepository sourceRepository;
    private final SourceCursorRepository sourceCursorRepository;
    private final OutboxRepository outboxRepository;
    private final SiteProfileCatalog siteProfileCatalog;
    private final NewsExecutionRequestFactory requestFactory;
    private final JobFailureHandler jobFailureHandler;
    private final ObjectMapper objectMapper;
    private final OrchestratorProperties properties;
    private final AccessAllocationService accessAllocationService;
    private final SourceAccessRequirementResolver accessRequirementResolver;
    private final ApplicationEventPublisher eventPublisher;

    public JobDispatchService(CrawlJobRepository crawlJobRepository,
                              JobAttemptRepository jobAttemptRepository,
                              SourceRepository sourceRepository,
                              SourceCursorRepository sourceCursorRepository,
                              OutboxRepository outboxRepository,
                              SiteProfileCatalog siteProfileCatalog,
                              NewsExecutionRequestFactory requestFactory,
                              JobFailureHandler jobFailureHandler,
                              ObjectMapper objectMapper,
                              OrchestratorProperties properties) {
        this(crawlJobRepository,jobAttemptRepository,sourceRepository,sourceCursorRepository,outboxRepository,
                siteProfileCatalog,requestFactory,jobFailureHandler,objectMapper,properties,null,null,null);
    }

    @Autowired
    public JobDispatchService(CrawlJobRepository crawlJobRepository,
                              JobAttemptRepository jobAttemptRepository,
                              SourceRepository sourceRepository,
                              SourceCursorRepository sourceCursorRepository,
                              OutboxRepository outboxRepository,
                              SiteProfileCatalog siteProfileCatalog,
                              NewsExecutionRequestFactory requestFactory,
                              JobFailureHandler jobFailureHandler,
                              ObjectMapper objectMapper,
                              OrchestratorProperties properties,
                              AccessAllocationService accessAllocationService,
                              SourceAccessRequirementResolver accessRequirementResolver,
                              ApplicationEventPublisher eventPublisher) {
        this.crawlJobRepository = crawlJobRepository;
        this.jobAttemptRepository = jobAttemptRepository;
        this.sourceRepository = sourceRepository;
        this.sourceCursorRepository = sourceCursorRepository;
        this.outboxRepository = outboxRepository;
        this.siteProfileCatalog = siteProfileCatalog;
        this.requestFactory = requestFactory;
        this.jobFailureHandler = jobFailureHandler;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.accessAllocationService=accessAllocationService;
        this.accessRequirementResolver=accessRequirementResolver;
        this.eventPublisher=eventPublisher;
    }

    @Transactional
    public int dispatchOnce() {
        List<CrawlJob> claimed = crawlJobRepository.claimForDispatch(properties.dispatchBatchSize());
        for (CrawlJob job : claimed) {
            dispatchSingle(job);
        }
        return claimed.size();
    }

    private void dispatchSingle(CrawlJob job) {
        if (job.route() == CollectorRoute.FACEBOOK_ADAPTER) {
            dispatchFacebook(job);
            return;
        }
        if (job.route() != CollectorRoute.CRAWLER_NEWS) {
            log.info("Route {} chưa được triển khai, dời job {} lại", job.route(), job.jobId());
            String errorMessage = "Route " + job.route() + " chưa được triển khai";
            if (giveUpIfDeferBudgetExhausted(job, "ROUTE_NOT_IMPLEMENTED", errorMessage)) {
                return;
            }
            crawlJobRepository.deferAfterDispatchFailure(job.jobId(), "ROUTE_NOT_IMPLEMENTED",
                    errorMessage, UNIMPLEMENTED_ROUTE_DEFER);
            return;
        }

        Optional<Source> source = sourceRepository.findById(job.sourceId());
        if (source.isEmpty()) {
            if (giveUpIfDeferBudgetExhausted(job, "SOURCE_NOT_FOUND", "Source không còn tồn tại")) {
                return;
            }
            crawlJobRepository.deferAfterDispatchFailure(job.jobId(), "SOURCE_NOT_FOUND",
                    "Source không còn tồn tại", NO_PROFILE_DEFER);
            return;
        }

        SiteProfileCatalog.ActiveSiteProfile profile;
        try {
            Optional<SiteProfileCatalog.ActiveSiteProfile> found = siteProfileCatalog.findActiveProfile(job.sourceId());
            if (found.isEmpty()) {
                String errorMessage = "Không có site profile ACTIVE cho source này bên crawler-service";
                if (giveUpIfDeferBudgetExhausted(job, "NO_ACTIVE_SITE_PROFILE", errorMessage)) {
                    return;
                }
                crawlJobRepository.deferAfterDispatchFailure(job.jobId(), "NO_ACTIVE_SITE_PROFILE",
                        errorMessage, NO_PROFILE_DEFER);
                return;
            }
            profile = found.get();
        } catch (OrchestratorException e) {
            if (giveUpIfDeferBudgetExhausted(job, e.code().name(), e.getMessage())) {
                return;
            }
            crawlJobRepository.deferAfterDispatchFailure(job.jobId(), e.code().name(), e.getMessage(), NO_PROFILE_DEFER);
            return;
        }

        // Cursor is only valid for the site profile version it was minted under — a stale cursor
        // after a profile re-activation is discarded rather than sent, never reused.
        String cursor = sourceCursorRepository.find(job.sourceId(), SourceCursor.DEFAULT_TARGET_ID)
                .filter(c -> c.profileVersion() != null && c.profileVersion() == profile.version())
                .map(SourceCursor::cursorValue)
                .orElse(null);

        UUID executionId = UUID.randomUUID();
        UUID commandId = UUID.randomUUID();
        Instant now = Instant.now();
        Instant deadline = now.plusSeconds(job.deadlineSeconds());

        UUID accessLeaseId = null;
        if (accessAllocationService != null && accessRequirementResolver != null) {
            var requirement=accessRequirementResolver.resolve(job.sourceId(),job.route());
            if (requirement.isPresent()) {
                var value=requirement.get();
                AllocationOutcome allocation=accessAllocationService.allocate(new AllocationRequest(
                        job.sourceId(),job.jobId(),executionId,"crawler-service",value.provider(),value.authType(),null,
                        Duration.ofSeconds(Math.min(job.deadlineSeconds(),120))));
                if (!allocation.allocated()) {
                    String message="Không có Source Access phù hợp: "+allocation.rejections();
                    if (giveUpIfDeferBudgetExhausted(job,"SOURCE_ACCESS_UNAVAILABLE",message)) return;
                    crawlJobRepository.deferAfterDispatchFailure(job.jobId(),"SOURCE_ACCESS_UNAVAILABLE",message,NO_PROFILE_DEFER);
                    return;
                }
                accessLeaseId=allocation.lease().id();
            }
        }

        NewsExecutionRequest request = requestFactory.build(
                job, source.get(), profile, executionId, commandId, cursor, deadline,accessLeaseId);
        NewsExecutionRequestedEvent event = NewsExecutionRequestedEvent.of(request);

        int attemptNo = jobAttemptRepository.findByJobId(job.jobId()).size() + 1;
        jobAttemptRepository.insert(new JobAttempt(
                executionId, job.jobId(), attemptNo, commandId, CollectorRoute.CRAWLER_NEWS,
                profile.id(), profile.version(), job.correlationId(), writeJson(request),
                AttemptStatus.DISPATCHED, null, null, null, null, null, null, null,
                deadline, now, null, now));

        outboxRepository.insert(new OutboxEvent(
                null, "JOB_ATTEMPT", executionId.toString(), properties.newsRequestTopic(),
                job.sourceId().toString(), NewsExecutionRequestedEvent.EVENT_TYPE, writeJson(event),
                OutboxEvent.STATUS_PENDING, 0, now, null, null, null, null));

        crawlJobRepository.markAttemptDispatched(job.jobId(), attemptNo, now);
    }

    private void dispatchFacebook(CrawlJob job) {
        Optional<Source> source = sourceRepository.findById(job.sourceId());
        if (source.isEmpty()) {
            deferUnresolvable(job, "SOURCE_NOT_FOUND", "Source không còn tồn tại");
            return;
        }
        UUID executionId = UUID.randomUUID();
        UUID commandId = UUID.randomUUID();
        Instant now = Instant.now();
        Instant deadline = now.plusSeconds(job.deadlineSeconds());
        UUID leaseId = null;
        if (accessAllocationService != null && accessRequirementResolver != null) {
            var requirement = accessRequirementResolver.resolve(job.sourceId(), job.route());
            if (requirement.isPresent()) {
                var value = requirement.get();
                AllocationOutcome allocation = accessAllocationService.allocate(new AllocationRequest(
                        job.sourceId(), job.jobId(), executionId, "facebook-adapter-service", value.provider(), value.authType(),
                        null, Duration.ofSeconds(job.deadlineSeconds())));
                if (!allocation.allocated()) {
                    deferUnresolvable(job, "SOURCE_ACCESS_UNAVAILABLE",
                            "Không có Facebook Access phù hợp: " + allocation.rejections());
                    return;
                }
                leaseId = allocation.lease().id();
            }
        }
        if (leaseId == null) {
            deferUnresolvable(job, "SOURCE_ACCESS_UNAVAILABLE", "Facebook source chưa có access profile được bind");
            return;
        }
        Map<String,Object> target = Map.of(
                "target_id", job.sourceId().toString(), "url", source.get().baseUrl(), "kind", "PAGE");
        Map<String,Object> request = new java.util.LinkedHashMap<>();
        request.put("execution_id", executionId); request.put("job_id", job.jobId());
        request.put("source_id", job.sourceId()); request.put("correlation_id", job.correlationId());
        request.put("mode", job.mode().name()); request.put("targets", List.of(target));
        request.put("max_items_per_target", job.maxItems()); request.put("max_total_items", job.maxItems());
        request.put("published_after", job.windowStart()); request.put("published_before", job.windowEnd());
        request.put("timeout_seconds", job.deadlineSeconds()); request.put("access_lease_id", leaseId);
        String requestJson = writeJson(request);
        int attemptNo = jobAttemptRepository.findByJobId(job.jobId()).size() + 1;
        jobAttemptRepository.insert(new JobAttempt(executionId, job.jobId(), attemptNo, commandId,
                CollectorRoute.FACEBOOK_ADAPTER, null, null, job.correlationId(), requestJson,
                AttemptStatus.DISPATCHED, null, null, null, null, null, null, null,
                deadline, now, null, now));
        crawlJobRepository.markAttemptDispatched(job.jobId(), attemptNo, now);
        if (eventPublisher == null) throw new IllegalStateException("Facebook dispatcher chưa được cấu hình");
        eventPublisher.publishEvent(new FacebookDispatchRequested(executionId, job.jobId(), leaseId,
                job.correlationId(), requestJson));
    }

    private void deferUnresolvable(CrawlJob job, String code, String message) {
        if (giveUpIfDeferBudgetExhausted(job, code, message)) return;
        crawlJobRepository.deferAfterDispatchFailure(job.jobId(), code, message, NO_PROFILE_DEFER);
    }

    /**
     * Guards against a permanently non-dispatchable job (unresolvable route/source/site-profile)
     * re-queuing forever without ever consuming an attempt or reaching the DLQ. {@code job} must
     * still be DISPATCHED (the status set by {@code claimForDispatch}) when this runs — giving up
     * here, before any defer call, lets {@code applyAttemptOutcome}'s WHERE guard match correctly.
     * Deferring first and then trying to give up would be rejected, since the job would already be
     * back in QUEUED.
     *
     * @return true if the job was given up (caller must not also defer)
     */
    private boolean giveUpIfDeferBudgetExhausted(CrawlJob job, String errorCode, String errorMessage) {
        if (job.deferCount() + 1 > properties.dispatchDeferMaxCount()) {
            jobFailureHandler.giveUp(job, null, job.correlationId(), GiveUpReason.DISPATCH_UNRESOLVABLE,
                    errorCode, errorMessage);
            return true;
        }
        return false;
    }

    /**
     * Finds crawl_job rows stuck in DISPATCHED with no corresponding DISPATCHED/RUNNING job_attempt
     * row — the orchestrator crashed between claiming the job and inserting its attempt row. The
     * only state in the system with no natural recovery path if it ever occurs.
     */
    @Transactional
    public void sweepOrphanedDispatches() {
        List<CrawlJob> orphaned = crawlJobRepository.findOrphanedDispatches(ORPHAN_DISPATCH_THRESHOLD);
        for (CrawlJob job : orphaned) {
            if (job.attemptCount() < job.maxAttempts()) {
                crawlJobRepository.requeueForRetry(job.jobId(), "ORPHANED_DISPATCH",
                        "Job bị bỏ dở giữa lúc dispatch (orchestrator crash?)", Duration.ofSeconds(30));
            } else {
                jobFailureHandler.giveUp(job, null, job.correlationId(), GiveUpReason.RETRY_BUDGET_EXHAUSTED,
                        "ORPHANED_DISPATCH", "Job bị bỏ dở giữa lúc dispatch (orchestrator crash?) và đã hết ngân sách retry");
            }
        }
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
