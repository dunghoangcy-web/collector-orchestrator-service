package vn.ebs.collector.orchestrator.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import vn.ebs.collector.orchestrator.domain.job.retry.NewsRetryClassifier;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryClassifier;

/**
 * {@link RetryClassifier} is a pure domain interface (must stay Spring-free per
 * ArchitectureTest), so its implementation is wired into the context here rather than via a
 * {@code @Component} annotation on the domain class itself.
 */
@Configuration
public class RetryConfig {

    @Bean
    public RetryClassifier retryClassifier() {
        return new NewsRetryClassifier();
    }
}
