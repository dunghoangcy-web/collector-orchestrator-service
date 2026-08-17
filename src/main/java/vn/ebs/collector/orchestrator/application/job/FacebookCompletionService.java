package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.domain.job.*;
import vn.ebs.collector.orchestrator.sourceaccess.application.AccessAllocationService;

import java.time.Instant;

@Service
public class FacebookCompletionService {
    private final JobAttemptRepository attempts;
    private final CrawlJobRepository jobs;
    private final SourceLifecycleService sourceLifecycle;
    private final JobFailureHandler failures;
    private final AccessAllocationService leases;
    private final ObjectMapper mapper;

    public FacebookCompletionService(JobAttemptRepository attempts, CrawlJobRepository jobs,
                                     SourceLifecycleService sourceLifecycle, JobFailureHandler failures,
                                     AccessAllocationService leases, ObjectMapper mapper) {
        this.attempts=attempts; this.jobs=jobs; this.sourceLifecycle=sourceLifecycle;
        this.failures=failures; this.leases=leases; this.mapper=mapper;
    }

    @Transactional
    public void complete(FacebookDispatchRequested event, String summaryJson) {
        try {
            JsonNode root=mapper.readTree(summaryJson); String status=root.path("status").asText("FAILED");
            JsonNode stats=root.path("stats");
            int discovered=stats.path("posts_discovered").asInt();
            int returned=stats.path("posts_returned").asInt();
            int duplicates=stats.path("duplicates_removed").asInt();
            ExecutionOutcome delta=new ExecutionOutcome(discovered,returned,returned,duplicates,Math.max(0,discovered-returned));
            JsonNode error=root.path("error");
            if (!error.isObject()) {
                JsonNode targetResults = root.path("target_results");
                if (targetResults.isArray()) {
                    for (JsonNode targetResult : targetResults) {
                        if (targetResult.path("error").isObject()) {
                            error = targetResult.path("error");
                            break;
                        }
                    }
                }
            }
            String errorCode=error.isObject()?text(error,"code"):null;
            String errorMessage=error.isObject()?text(error,"message"):null;
            Boolean retryable=error.isObject()?error.path("retryable").asBoolean(false):null;
            Integer retryAfter=error.isObject()&&error.hasNonNull("retry_after_seconds")?error.get("retry_after_seconds").asInt():null;
            AttemptStatus attemptStatus=switch(status){case "SUCCEEDED"->AttemptStatus.SUCCEEDED;case "PARTIAL"->AttemptStatus.PARTIAL;case "CANCELLED"->AttemptStatus.CANCELLED;default->AttemptStatus.FAILED;};
            attempts.applySummary(event.executionId(),attemptStatus,summaryJson,firstCursor(root),errorCode,errorMessage,
                    retryable,retryAfter,text(root,"adapter_version"),Instant.now());
            CrawlJob job=jobs.findById(event.jobId()).orElseThrow();
            switch(status){
                case "SUCCEEDED","PARTIAL" -> jobs.applyAttemptOutcome(job.jobId(),status.equals("SUCCEEDED")?CrawlJobStatus.COMPLETED:CrawlJobStatus.PARTIAL_SUCCESS,
                        delta,errorCode,errorMessage,true,Instant.now()).ifPresent(value->sourceLifecycle.applyJobOutcome(value.sourceId(),value.status(),delta.published()));
                case "CANCELLED" -> jobs.applyAttemptOutcome(job.jobId(),CrawlJobStatus.CANCELLED,delta,errorCode,errorMessage,true,Instant.now());
                default -> failures.handleFailure(job,event.executionId(),event.correlationId(),delta,
                        errorCode==null?"FACEBOOK_CRAWL_FAILED":errorCode,errorMessage,retryable,retryAfter,false);
            }
        } catch (Exception malformed) {
            transportFailedInternal(event,"Facebook summary không hợp lệ: "+malformed.getMessage());
        } finally {
            leases.release(event.leaseId(),"facebook-adapter-service","EXECUTION_TERMINAL");
        }
    }

    @Transactional
    public void transportFailed(FacebookDispatchRequested event,String message) {
        try { transportFailedInternal(event,message); }
        finally { leases.release(event.leaseId(),"facebook-adapter-service","DISPATCH_FAILED"); }
    }

    private void transportFailedInternal(FacebookDispatchRequested event,String message) {
        attempts.applySummary(event.executionId(),AttemptStatus.FAILED,"{\"status\":\"FAILED\",\"error\":\"FACEBOOK_DISPATCH_FAILED\"}",
                null,"FACEBOOK_DISPATCH_FAILED",message,true,30,null,Instant.now());
        jobs.findById(event.jobId()).ifPresent(job->failures.handleFailure(job,event.executionId(),event.correlationId(),
                ExecutionOutcome.zero(),"FACEBOOK_DISPATCH_FAILED",message,true,30,false));
    }
    private static String text(JsonNode node,String field){return node.hasNonNull(field)?node.get(field).asText():null;}
    private static String firstCursor(JsonNode root){JsonNode values=root.path("target_results");return values.isArray()&&values.size()>0?text(values.get(0),"next_cursor"):null;}
}
