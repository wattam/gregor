package gregor.config.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("gregor.webhook.lifecycle")
public record LifecycleProperties(boolean writesEnabled) {}
