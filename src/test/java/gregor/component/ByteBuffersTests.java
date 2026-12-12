package gregor.component;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

class ByteBuffersTests {

    @Test
    void copiesOnlyTheRemainingWindowWithoutMovingOrAliasingIt() {
        byte[] bytes = {9, 1, 2, 8};
        ByteBuffer heapByteBuffer = ByteBuffer.wrap(bytes);
        ByteBuffer directByteBuffer = ByteBuffer.allocateDirect(4).put(bytes).flip();
        ByteBuffer slicedByteBuffer = ByteBuffer.wrap(new byte[]{7, 9, 1, 2, 8, 6}).slice(1, 4);
        for (ByteBuffer byteBuffer : List.of(heapByteBuffer, directByteBuffer, slicedByteBuffer, directByteBuffer.asReadOnlyBuffer())) {
            byteBuffer.position(1).limit(3);
            byte[] copiedBytes = ByteBuffers.copyRemaining(byteBuffer);
            Assertions.assertThat(copiedBytes).containsExactly(1, 2);
            copiedBytes[0] = 0;
            Assertions.assertThat(byteBuffer.get(1)).isEqualTo((byte) 1);
            Assertions.assertThat(byteBuffer.position()).isOne();
            Assertions.assertThat(byteBuffer.limit()).isEqualTo(3);
            byteBuffer.position(3);
            Assertions.assertThat(ByteBuffers.copyRemaining(byteBuffer)).isEmpty();
            Assertions.assertThat(byteBuffer.position()).isEqualTo(3);
            Assertions.assertThat(byteBuffer.limit()).isEqualTo(3);
        }
    }
}
