package gregor.dto;

public record WebhookDeferral(DeferralReason deferralReason, RetryPublication retryPublication) {}
