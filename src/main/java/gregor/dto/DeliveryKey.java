package gregor.dto;

import lombok.NonNull;

import java.util.UUID;

public record DeliveryKey(@NonNull UUID tenantId, @NonNull UUID eventId, @NonNull UUID endpointId) {}
