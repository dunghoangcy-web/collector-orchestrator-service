package vn.ebs.collector.orchestrator.domain.job.retry;

/** Maps a route's raw error code string onto a route-neutral {@link RetryClass}. */
public interface RetryClassifier {

    RetryClass classify(String errorCode);
}
