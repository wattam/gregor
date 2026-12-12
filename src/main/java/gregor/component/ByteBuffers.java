package gregor.component;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.nio.ByteBuffer;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ByteBuffers {

    public static byte[] copyRemaining(ByteBuffer byteBuffer) {
        byte[] bytes = new byte[byteBuffer.remaining()];
        byteBuffer.get(byteBuffer.position(), bytes);
        return bytes;
    }
}
