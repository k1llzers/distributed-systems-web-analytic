package com.example.webanalytics.collector.transport;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * Reads a request body into memory but never more than {@code maxBytes + 1} bytes, so the limit
 * holds for chunked bodies and bodies without Content-Length too. A declared Content-Length above
 * the limit is rejected before reading anything.
 */
public final class BoundedBodyReader {

    private BoundedBodyReader() {
    }

    /**
     * @param contentLength declared length, or -1 if unknown (chunked / no header)
     * @throws PayloadTooLargeException if the body is larger than {@code maxBytes}
     */
    public static byte[] read(InputStream in, long contentLength, int maxBytes) throws IOException {
        if (contentLength > maxBytes) {
            throw new PayloadTooLargeException(maxBytes);
        }
        int initial = contentLength >= 0 ? (int) contentLength : Math.min(maxBytes, 1024);
        ByteArrayOutputStream out = new ByteArrayOutputStream(initial);
        byte[] buffer = new byte[Math.min(maxBytes + 1, 4096)];
        int total = 0;
        int read;
        while ((read = in.read(buffer, 0, Math.min(buffer.length, maxBytes + 1 - total))) != -1) {
            total += read;
            if (total > maxBytes) {
                throw new PayloadTooLargeException(maxBytes);
            }
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }
}
