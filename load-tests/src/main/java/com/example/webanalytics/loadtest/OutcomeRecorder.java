package com.example.webanalytics.loadtest;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;

/**
 * Per-request outcome log of a run ({@code outcomes.csv.gz}): {@code index,outcome,status,startMs,latencyMs,bytes}.
 * Only the event index is stored — the event itself is regenerated from it — so the manifest stays small.
 *
 * <p>Outcome: {@code A} accepted (HTTP 202 = Kafka ACK), {@code R} rejected (4xx: definitely not published),
 * {@code U} unknown (5xx, timeout, network error: the record may or may not be in Kafka). Status {@code 0} =
 * no HTTP response. Called from Gatling threads: {@link #record} only enqueues; one writer thread does the I/O.
 */
public final class OutcomeRecorder implements AutoCloseable {

    public static final String FILE = "outcomes.csv.gz";
    private static final String POISON = "";

    private final LinkedBlockingQueue<String> queue = new LinkedBlockingQueue<>();
    private final Thread writer;
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong unknown = new AtomicLong();
    private final AtomicLong bytesTotal = new AtomicLong();
    private final AtomicLong bytesMin = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong bytesMax = new AtomicLong();
    private final AtomicLong firstStart = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong lastStart = new AtomicLong();
    private volatile IOException failure;

    public OutcomeRecorder(Path runDir) throws IOException {
        Path file = runDir.resolve(FILE);
        if (Files.exists(file)) {
            throw new IOException(file + " exists: a run directory records exactly one simulation (use a new runId)");
        }
        BufferedWriter out = new BufferedWriter(new OutputStreamWriter(
                new GZIPOutputStream(Files.newOutputStream(file), 1 << 16), StandardCharsets.US_ASCII), 1 << 16);
        out.write("index,outcome,status,startMs,latencyMs,bytes\n");
        writer = new Thread(() -> drain(out), "outcome-recorder");
        writer.setDaemon(true);
        writer.start();
    }

    public static char classify(int status) {
        if (status == 202) {
            return 'A';
        }
        return status >= 400 && status < 500 ? 'R' : 'U';
    }

    /** @param status HTTP status, 0 if there was no response */
    public void record(long index, int status, long startMs, long latencyMs, int bytes) {
        char outcome = classify(status);
        (outcome == 'A' ? accepted : outcome == 'R' ? rejected : unknown).incrementAndGet();
        bytesTotal.addAndGet(bytes);
        bytesMin.accumulateAndGet(bytes, Math::min);
        bytesMax.accumulateAndGet(bytes, Math::max);
        firstStart.accumulateAndGet(startMs, Math::min);
        lastStart.accumulateAndGet(startMs, Math::max);
        queue.add(index + "," + outcome + "," + status + "," + startMs + "," + latencyMs + "," + bytes);
    }

    public long accepted() {
        return accepted.get();
    }

    public long rejected() {
        return rejected.get();
    }

    public long unknown() {
        return unknown.get();
    }

    public long recorded() {
        return accepted.get() + rejected.get() + unknown.get();
    }

    public long bytesTotal() {
        return bytesTotal.get();
    }

    public long bytesMin() {
        return recorded() == 0 ? 0 : bytesMin.get();
    }

    public long bytesMax() {
        return bytesMax.get();
    }

    /** Milliseconds between the first and the last recorded request start. */
    public long startSpanMs() {
        return recorded() == 0 ? 0 : lastStart.get() - firstStart.get();
    }

    private void drain(BufferedWriter out) {
        try (out) {
            while (true) {
                String line = queue.poll(1, TimeUnit.SECONDS);
                if (line == POISON) {
                    return;
                }
                if (line != null) {
                    out.write(line);
                    out.write('\n');
                }
            }
        } catch (IOException e) {
            failure = e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        queue.add(POISON);
        try {
            writer.join(TimeUnit.MINUTES.toMillis(2));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (writer.isAlive()) {
            throw new IllegalStateException("outcome writer did not finish");
        }
        if (failure != null) {
            throw new UncheckedIOException(failure);
        }
    }
}
