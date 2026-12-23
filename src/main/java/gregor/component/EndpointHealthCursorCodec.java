package gregor.component;

import gregor.dto.EndpointHealthCursor;
import gregor.entity.EndpointHealthKey;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointHealthCursorCodec {

    // Token, tenant UUID, and endpoint UUID.
    private static final int CURSOR_BYTES = Long.BYTES * 5;

    public static String encode(EndpointHealthCursor endpointHealthCursor) {
        UUID tenantId = endpointHealthCursor.endpointHealthKey().tenantId();
        UUID endpointId = endpointHealthCursor.endpointHealthKey().endpointId();
        byte[] cursorBytes = ByteBuffer
                .allocate(CURSOR_BYTES)
                .putLong(endpointHealthCursor.token())
                .putLong(tenantId.getMostSignificantBits())
                .putLong(tenantId.getLeastSignificantBits())
                .putLong(endpointId.getMostSignificantBits())
                .putLong(endpointId.getLeastSignificantBits())
                .array();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(cursorBytes);
    }

    public static EndpointHealthCursor decode(String cursor) {
        byte[] cursorBytes;
        try {
            cursorBytes = Base64.getUrlDecoder().decode(cursor);
        } catch (IllegalArgumentException exception) {
            throw invalidCursor();
        }
        if (cursorBytes.length != CURSOR_BYTES) {
            throw invalidCursor();
        }
        ByteBuffer byteBuffer = ByteBuffer.wrap(cursorBytes);
        long token = byteBuffer.getLong();
        UUID tenantId = new UUID(byteBuffer.getLong(), byteBuffer.getLong());
        UUID endpointId = new UUID(byteBuffer.getLong(), byteBuffer.getLong());
        EndpointHealthCursor endpointHealthCursor = new EndpointHealthCursor(token, new EndpointHealthKey(tenantId, endpointId));
        // The decoder accepts padding and noncanonical trailing bits.
        if (!Objects.equals(encode(endpointHealthCursor), cursor)) {
            throw invalidCursor();
        }
        return endpointHealthCursor;
    }

    private static IllegalArgumentException invalidCursor() {
        return new IllegalArgumentException("Endpoint health cursor is invalid");
    }
}
