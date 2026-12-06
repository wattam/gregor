package gregor.dto;

import java.util.UUID;

public record ReplayAcceptedResponse(UUID eventId, UUID replayCommandId) {}
