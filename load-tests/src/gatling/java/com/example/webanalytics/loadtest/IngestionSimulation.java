package com.example.webanalytics.loadtest;

import static io.gatling.javaapi.core.CoreDsl.ByteArrayBody;
import static io.gatling.javaapi.core.CoreDsl.constantUsersPerSec;
import static io.gatling.javaapi.core.CoreDsl.doIf;
import static io.gatling.javaapi.core.CoreDsl.exec;
import static io.gatling.javaapi.core.CoreDsl.pause;
import static io.gatling.javaapi.core.CoreDsl.responseTimeInMillis;
import static io.gatling.javaapi.core.CoreDsl.scenario;
import static io.gatling.javaapi.core.CoreDsl.tryMax;
import static io.gatling.javaapi.http.HttpDsl.http;
import static io.gatling.javaapi.http.HttpDsl.status;

import com.example.webanalytics.contracts.WebEventJsonMapper;
import com.example.webanalytics.contracts.proto.WebEvent;
import io.gatling.javaapi.core.ChainBuilder;
import io.gatling.javaapi.core.OpenInjectionStep;
import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Session;
import io.gatling.javaapi.core.Simulation;
import io.gatling.javaapi.http.HttpProtocolBuilder;
import io.gatling.javaapi.http.HttpRequestActionBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Ingestion load (docs/04 §2): open arrival-rate model, one event per HTTP request, through HAProxy.
 * Same logical dataset for both formats; only {@code loadtest.format} changes the wire encoding.
 *
 * <p>Phases: warm-up then steady interval at the same rate; requests are named {@code event warmup} /
 * {@code event steady} so the Gatling report shows the steady interval separately. Main performance runs do
 * not retry ({@code loadtest.retries=0}); a resilience run retries unknown outcomes (5xx / network error) with the
 * same eventId up to {@code retries} times, never 4xx. Every request's final outcome goes to the run manifest.
 *
 * <pre>
 * ./gradlew :load-tests:gatlingRun --simulation com.example.webanalytics.loadtest.IngestionSimulation \
 *     -Ploadtest.runId=&lt;id&gt; -Ploadtest.format=json|protobuf -Ploadtest.rate=500 \
 *     -Ploadtest.warmup=PT30S -Ploadtest.steady=PT120S [-Ploadtest.retries=0] [-Ploadtest.connections=32]
 * </pre>
 */
public class IngestionSimulation extends Simulation {

    private final Params params = Params.fromSystem();
    private final Path runDir = params.runDir();
    private final String format = params.get("format", "json").toLowerCase();
    private final double rate = params.getDouble("rate", 20);
    private final Duration warmup = Duration.parse(params.get("warmup", "PT30S"));
    private final Duration steady = Duration.parse(params.get("steady", "PT120S"));
    private final int retries = params.getInt("retries", 0);
    private final Duration retryBackoff = Duration.parse(params.get("retryBackoff", "PT1S"));
    private final int connections = params.getInt("connections", 32);
    private final String baseUrl = params.get("baseUrl", "http://127.0.0.1:8080");

    private final EventGenerator generator;
    private final OutcomeRecorder recorder;
    private final AtomicLong nextIndex = new AtomicLong();
    private volatile long injectionStartMs;
    private Instant startedAt;
    /** Load-generator JVM CPU time, sampled every second (docs/04: the generator shares the host). */
    private final List<long[]> cpuSamples = java.util.Collections.synchronizedList(new ArrayList<>());
    private final ScheduledExecutorService cpuSampler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "loadgen-cpu-sampler");
        t.setDaemon(true);
        return t;
    });

    public IngestionSimulation() {
        if (!format.equals("json") && !format.equals("protobuf")) {
            throw new IllegalArgumentException("loadtest.format must be json or protobuf: " + format);
        }
        try {
            DatasetSpec spec = DatasetSpec.read(runDir);
            generator = new EventGenerator(spec, Sites.read(runDir, spec));
            recorder = new OutcomeRecorder(runDir);
        } catch (IOException e) {
            throw new UncheckedIOException("run " + runDir + " not set up (run :load-tests:registerSites first)", e);
        }
        String contentType = format.equals("json") ? "application/json" : "application/x-protobuf";

        Iterator<Map<String, Object>> events = Stream.generate(() -> {
            long index = nextIndex.getAndIncrement();
            WebEvent event = generator.event(index);
            byte[] body = format.equals("json") ? WebEventJsonMapper.encode(event) : event.toByteArray();
            long now = System.currentTimeMillis();
            if (index == 0) {
                injectionStartMs = now; // phases are measured from the first injected request
            }
            String phase = now - injectionStartMs < warmup.toMillis() ? "warmup" : "steady";
            return Map.<String, Object>of("index", index, "body", body, "startMs", now, "phase", phase);
        }).iterator();

        HttpRequestActionBuilder post = http(session -> "event " + session.getString("phase"))
                .post("/api/v1/events")
                .header("Content-Type", contentType)
                .body(ByteArrayBody(session -> (byte[]) session.get("body")))
                .check(status().saveAs("status"), responseTimeInMillis().saveAs("latencyMs"))
                // KO in the report: anything but 202 (main runs); only unknown outcomes (resilience runs, retried).
                .check(retries == 0 ? status().is(202) : status().lt(500));

        ChainBuilder send = retries == 0
                ? exec(post)
                : tryMax(retries + 1, "attempt").on(
                        doIf(session -> session.getInt("attempt") > 0).then(pause(retryBackoff)),
                        exec(session -> session.remove("status").remove("latencyMs")),
                        exec(post));

        ScenarioBuilder scenario = scenario("ingest " + format)
                .feed(events)
                .exec(send)
                .exec(this::record);

        HttpProtocolBuilder protocol = http.baseUrl(baseUrl)
                .shareConnections()
                .maxConnectionsPerHost(connections)
                .acceptHeader("application/json")
                .disableCaching()
                .disableWarmUp();

        List<OpenInjectionStep> injection = new ArrayList<>();
        if (!warmup.isZero()) {
            injection.add(constantUsersPerSec(rate).during(warmup));
        }
        injection.add(constantUsersPerSec(rate).during(steady));
        setUp(scenario.injectOpen(injection)).protocols(protocol)
                .maxDuration(warmup.plus(steady).plusMinutes(2));
    }

    private Session record(Session session) {
        int status = session.contains("status") ? session.getInt("status") : 0;
        long startMs = session.getLong("startMs");
        long latency = session.contains("latencyMs")
                ? session.getLong("latencyMs") : System.currentTimeMillis() - startMs;
        recorder.record(session.getLong("index"), status, startMs - injectionStartMs, latency,
                ((byte[]) session.get("body")).length);
        return session;
    }

    @Override
    public void before() {
        startedAt = Instant.now();
        injectionStartMs = System.currentTimeMillis(); // replaced by the first request's start
        var os = (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory.getOperatingSystemMXBean();
        cpuSampler.scheduleAtFixedRate(() -> cpuSamples.add(new long[] {System.currentTimeMillis(),
                os.getProcessCpuTime()}), 0, 1, TimeUnit.SECONDS);
    }

    /** Cores used by this JVM on average over the steady interval; NaN without samples. */
    private double steadyCpuCores() {
        long from = injectionStartMs + warmup.toMillis();
        long to = from + steady.toMillis();
        List<long[]> in;
        synchronized (cpuSamples) {
            in = cpuSamples.stream().filter(s -> s[0] >= from && s[0] <= to).toList();
        }
        if (in.size() < 2) {
            return Double.NaN;
        }
        long[] first = in.get(0);
        long[] last = in.get(in.size() - 1);
        return (last[1] - first[1]) / 1e6 / (last[0] - first[0]);
    }

    @Override
    public void after() {
        cpuSampler.shutdownNow();
        recorder.close();
        Instant finishedAt = Instant.now();
        Properties manifest = new Properties();
        manifest.setProperty("runId", runDir.getFileName().toString());
        manifest.setProperty("simulation", getClass().getName());
        manifest.setProperty("gitCommit", params.get("gitCommit", "unknown"));
        manifest.setProperty("baseUrl", baseUrl);
        manifest.setProperty("format", format);
        manifest.setProperty("offeredRatePerSec", Double.toString(rate));
        manifest.setProperty("warmup", warmup.toString());
        manifest.setProperty("steady", steady.toString());
        manifest.setProperty("retries", Integer.toString(retries));
        manifest.setProperty("retryBackoff", retryBackoff.toString());
        manifest.setProperty("connections", Integer.toString(connections));
        manifest.setProperty("startedAt", startedAt.toString());
        manifest.setProperty("injectionStartedAt", Instant.ofEpochMilli(injectionStartMs).toString());
        manifest.setProperty("loadGenCpuCoresSteady", String.format(java.util.Locale.ROOT, "%.2f", steadyCpuCores()));
        manifest.setProperty("hostCpus", Integer.toString(Runtime.getRuntime().availableProcessors()));
        manifest.setProperty("finishedAt", finishedAt.toString());
        manifest.setProperty("generated", Long.toString(nextIndex.get()));
        manifest.setProperty("recorded", Long.toString(recorder.recorded()));
        manifest.setProperty("accepted", Long.toString(recorder.accepted()));
        manifest.setProperty("rejected", Long.toString(recorder.rejected()));
        manifest.setProperty("unknownOutcome", Long.toString(recorder.unknown()));
        double spanSec = Math.max(1, recorder.startSpanMs()) / 1000.0;
        manifest.setProperty("startedRatePerSec", String.format(java.util.Locale.ROOT, "%.1f", recorder.recorded() / spanSec));
        manifest.setProperty("acceptedRatePerSec", String.format(java.util.Locale.ROOT, "%.1f", recorder.accepted() / spanSec));
        manifest.setProperty("payloadBytesMin", Long.toString(recorder.bytesMin()));
        manifest.setProperty("payloadBytesMax", Long.toString(recorder.bytesMax()));
        manifest.setProperty("payloadBytesAvg", String.format(java.util.Locale.ROOT, "%.1f",
                recorder.recorded() == 0 ? 0.0 : (double) recorder.bytesTotal() / recorder.recorded()));
        try (Writer out = Files.newBufferedWriter(runDir.resolve("manifest.properties"), StandardCharsets.UTF_8)) {
            manifest.store(out, "Ingestion run manifest (dataset: dataset.properties, sites.csv; per request: "
                    + OutcomeRecorder.FILE + ")");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        System.out.printf("[loadtest] run %s %s: generated=%d accepted=%d rejected=%d unknown=%d -> %s%n",
                runDir.getFileName(), format, nextIndex.get(), recorder.accepted(), recorder.rejected(),
                recorder.unknown(), runDir);
    }
}
