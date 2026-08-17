package vn.ebs.collector.orchestrator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ebs.facebook-adapter")
public record FacebookAdapterProperties(String baseUrl) {}
