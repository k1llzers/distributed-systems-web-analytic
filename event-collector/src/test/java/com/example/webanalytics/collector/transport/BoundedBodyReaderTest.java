package com.example.webanalytics.collector.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class BoundedBodyReaderTest {

    private static final int MAX = 16384;

    @Test
    void bodyOfExactlyTheLimitIsRead() throws Exception {
        byte[] body = new byte[MAX];
        assertThat(BoundedBodyReader.read(new ByteArrayInputStream(body), MAX, MAX)).hasSize(MAX);
        assertThat(BoundedBodyReader.read(new ByteArrayInputStream(body), -1, MAX)).hasSize(MAX);
    }

    @Test
    void emptyBodyIsRead() throws Exception {
        assertThat(BoundedBodyReader.read(new ByteArrayInputStream(new byte[0]), -1, MAX)).isEmpty();
    }

    @Test
    void unknownLengthBodyOverTheLimitIsRejectedAfterReadingAtMostLimitPlusOne() {
        CountingStream in = new CountingStream(new ByteArrayInputStream(new byte[10 * MAX]));
        assertThatThrownBy(() -> BoundedBodyReader.read(in, -1, MAX)).isInstanceOf(PayloadTooLargeException.class);
        assertThat(in.count.get()).isEqualTo(MAX + 1);
    }

    @Test
    void declaredContentLengthOverTheLimitIsRejectedWithoutReading() {
        CountingStream in = new CountingStream(new ByteArrayInputStream(new byte[MAX + 1]));
        assertThatThrownBy(() -> BoundedBodyReader.read(in, MAX + 1, MAX)).isInstanceOf(PayloadTooLargeException.class);
        assertThat(in.count.get()).isZero();
    }

    @Test
    void understatedContentLengthStillCannotExceedTheLimit() {
        CountingStream in = new CountingStream(new ByteArrayInputStream(new byte[MAX + 100]));
        assertThatThrownBy(() -> BoundedBodyReader.read(in, 10, MAX)).isInstanceOf(PayloadTooLargeException.class);
        assertThat(in.count.get()).isEqualTo(MAX + 1);
    }

    private static final class CountingStream extends InputStream {
        private final InputStream delegate;
        private final AtomicLong count = new AtomicLong();

        CountingStream(InputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public int read() throws java.io.IOException {
            int b = delegate.read();
            if (b >= 0) {
                count.incrementAndGet();
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws java.io.IOException {
            int n = delegate.read(b, off, len);
            if (n > 0) {
                count.addAndGet(n);
            }
            return n;
        }
    }
}
