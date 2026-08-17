package vn.ebs.collector.orchestrator.sourceaccess.application;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.AuthType;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.Provider;

import java.util.Optional;
import java.util.UUID;

@Component
public class SourceAccessRequirementResolver {
    private final JdbcClient jdbc;
    public SourceAccessRequirementResolver(JdbcClient jdbc) { this.jdbc=jdbc; }

    public Optional<Requirement> resolve(UUID sourceId, CollectorRoute route) {
        if (route == CollectorRoute.FACEBOOK_ADAPTER || route == CollectorRoute.FB_BROWSER_AGENT) {
            return Optional.of(new Requirement(Provider.FACEBOOK, AuthType.BROWSER_SESSION));
        }
        boolean hasBinding=jdbc.sql("SELECT EXISTS(SELECT 1 FROM collector.source_access_binding WHERE source_id=:id AND enabled=true)")
                .param("id",sourceId).query(Boolean.class).single();
        if (!hasBinding) return Optional.empty();
        return Optional.of(switch (route) {
            case CRAWLER_NEWS -> new Requirement(Provider.HTTP_API,AuthType.API_KEY);
            case FACEBOOK_ADAPTER, FB_BROWSER_AGENT -> throw new IllegalStateException("Facebook requirement already resolved");
            case GRAPH_API -> new Requirement(Provider.HTTP_API,AuthType.API_KEY);
            case SPECIALIZED -> throw new IllegalArgumentException("SPECIALIZED access requirement chưa được định nghĩa");
        });
    }
    public record Requirement(Provider provider,AuthType authType) {}
}
