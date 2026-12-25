package gregor.dto;

import java.time.Instant;

public record DeferralTarget(Instant decidedAt, Instant deferredUntil) {}
