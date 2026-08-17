package vn.ebs.collector.orchestrator.sourceaccess.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ebs.source-access")
public record SourceAccessProperties(
        String secretStore, String openBaoUrl, String openBaoToken, String openBaoMount,
        int grantTtlSeconds, int leaseTtlSeconds, int uploadTokenTtlSeconds) {
    public SourceAccessProperties {
        secretStore = secretStore == null ? "memory" : secretStore;
        openBaoUrl = openBaoUrl == null ? "http://localhost:8200" : openBaoUrl;
        openBaoToken = openBaoToken == null ? "" : openBaoToken;
        openBaoMount = openBaoMount == null ? "secret" : openBaoMount;
        grantTtlSeconds = grantTtlSeconds <= 0 ? 60 : grantTtlSeconds;
        leaseTtlSeconds = leaseTtlSeconds <= 0 ? 120 : leaseTtlSeconds;
        uploadTokenTtlSeconds = uploadTokenTtlSeconds <= 0 ? 600 : uploadTokenTtlSeconds;
    }
}
