package com.example.webanalytics.loadtest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.Writer;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

/**
 * Summary of one measured run (docs/04 §3 "Методика", "Формат результатів"), for the <b>steady interval</b>
 * (first injected request + warm-up .. + steady):
 * <ul>
 *   <li>client: offered / started / accepted rate, error %, latency percentiles ({@code outcomes.csv.gz}),
 *       load-generator CPU and host CPU load ({@code manifest.properties});</li>
 *   <li>server: Prometheus queries evaluated at the end of the steady interval over its length (accepted and
 *       stored rows/s per instance, HTTP/publish/INSERT/end-to-end percentiles, batch size distribution, errors);
 *       raw responses in {@code prometheus.json}, a few rate series in {@code prometheus-range.json};</li>
 *   <li>committed group lag trend ({@code lag.csv}), container CPU/RAM ({@code docker-stats.csv}), drain time
 *       ({@code drain.txt}) and the oracle report — all written by {@code scripts/run-measured.sh}.</li>
 * </ul>
 * Writes {@code summary.properties} (machine readable, used by {@link ResultsTable}) and {@code summary.md}.
 *
 * <p>{@code ./gradlew :load-tests:runSummary -Ploadtest.runId=<id> [-Ploadtest.prometheusUrl=http://127.0.0.1:9090]}
 */
public final class RunSummary {

    static final String PROPERTIES = "summary.properties";
    private static final ObjectMapper JSON = new ObjectMapper();

    private RunSummary() {
    }

    public static void main(String[] args) throws Exception {
        Params params = Params.fromSystem();
        Path runDir = params.runDir();
        Map<String, String> s = summarize(runDir, params.get("prometheusUrl", "http://127.0.0.1:9090"));
        Properties out = new Properties();
        out.putAll(s);
        try (Writer w = Files.newBufferedWriter(runDir.resolve(PROPERTIES), StandardCharsets.UTF_8)) {
            out.store(w, "Steady-interval summary of " + runDir.getFileName());
        }
        String md = markdown(s);
        Files.writeString(runDir.resolve("summary.md"), md);
        System.out.println(md);
    }

    static Map<String, String> summarize(Path runDir, String prometheusUrl) throws IOException, InterruptedException {
        Properties manifest = properties(runDir.resolve("manifest.properties"));
        Properties run = properties(runDir.resolve("run.properties")); // topology, notes, compose files (script)
        long warmupMs = Duration.parse(manifest.getProperty("warmup")).toMillis();
        long steadyMs = Duration.parse(manifest.getProperty("steady")).toMillis();
        long injectionStart = Instant.parse(manifest.getProperty("injectionStartedAt",
                manifest.getProperty("startedAt"))).toEpochMilli();
        long steadyStart = injectionStart + warmupMs;
        long steadyEnd = steadyStart + steadyMs;
        double steadySec = steadyMs / 1000.0;

        Map<String, String> s = new LinkedHashMap<>();
        s.put("run", runDir.getFileName().toString());
        s.put("topology", run.getProperty("topology", "?"));
        s.put("notes", run.getProperty("notes", ""));
        s.put("composeFiles", run.getProperty("composeFiles", "?"));
        s.put("maxPollRecords", run.getProperty("maxPollRecords", "?"));
        s.put("gitCommit", manifest.getProperty("gitCommit", "?"));
        s.put("format", manifest.getProperty("format"));
        s.put("steadyStart", Instant.ofEpochMilli(steadyStart).toString());
        s.put("steadyEnd", Instant.ofEpochMilli(steadyEnd).toString());
        s.put("steadySeconds", fmt(steadySec, 0));
        s.put("offeredPerSec", fmt(Double.parseDouble(manifest.getProperty("offeredRatePerSec")), 0));

        // --- client side (steady interval by request start) ---
        List<Long> latencies = new ArrayList<>();
        long requests = 0;
        long accepted = 0;
        try (BufferedReader in = gz(runDir.resolve(OutcomeRecorder.FILE))) {
            in.readLine();
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                String[] c = line.split(",");
                long startMs = Long.parseLong(c[3]);
                if (startMs < warmupMs || startMs >= warmupMs + steadyMs) {
                    continue;
                }
                requests++;
                if (c[1].equals("A")) {
                    accepted++;
                }
                latencies.add(Long.parseLong(c[4]));
            }
        }
        long[] sorted = latencies.stream().mapToLong(Long::longValue).sorted().toArray();
        s.put("startedPerSec", fmt(requests / steadySec, 0));
        s.put("acceptedPerSec", fmt(accepted / steadySec, 0));
        s.put("errorsPct", fmt(requests == 0 ? 0 : 100.0 * (requests - accepted) / requests, 2));
        s.put("clientP50Ms", pct(sorted, 0.50));
        s.put("clientP95Ms", pct(sorted, 0.95));
        s.put("clientP99Ms", pct(sorted, 0.99));
        s.put("clientMaxMs", sorted.length == 0 ? "-" : Long.toString(sorted[sorted.length - 1]));
        s.put("runAccepted", manifest.getProperty("accepted"));
        s.put("runRejected", manifest.getProperty("rejected"));
        s.put("runUnknown", manifest.getProperty("unknownOutcome"));
        s.put("payloadBytesAvg", manifest.getProperty("payloadBytesAvg"));
        s.put("loadGenCores", manifest.getProperty("loadGenCpuCoresSteady", "?"));
        double hostSum = 0;
        int hostN = 0;
        Path hostCpu = runDir.resolve("host-cpu.csv"); // Windows host sampler (host-cpu.ps1): epochMs,busy%
        if (Files.exists(hostCpu)) {
            for (String line : Files.readAllLines(hostCpu)) {
                String[] c = line.split(",");
                if (c.length == 2 && c[0].matches("\\d+") && Long.parseLong(c[0]) >= steadyStart
                        && Long.parseLong(c[0]) <= steadyEnd) {
                    hostSum += Double.parseDouble(c[1]);
                    hostN++;
                }
            }
        }
        s.put("hostCpuPct", hostN == 0 ? "?" : fmt(hostSum / hostN, 0));

        // --- server side (Prometheus) ---
        Prometheus prom = new Prometheus(prometheusUrl, steadyEnd / 1000.0, Math.round(steadySec));
        String w = "[" + Math.round(steadySec) + "s]";
        s.put("collectorAcceptedPerSec", prom.scalar("sum(increase(collector_events_accepted_total" + w + "))/" + steadySec, 0));
        s.put("collectorAcceptedPerSecByInstance", prom.byLabel(
                "sum by (instance) (increase(collector_events_accepted_total" + w + "))/" + steadySec, "instance", 0));
        s.put("collectorHttpP95Ms", prom.quantileMs(0.95, "http_server_requests_seconds_bucket{job=\"collector\",uri=\"/api/v1/events\"}"));
        s.put("collectorHttpP99Ms", prom.quantileMs(0.99, "http_server_requests_seconds_bucket{job=\"collector\",uri=\"/api/v1/events\"}"));
        s.put("publishP95Ms", prom.quantileMs(0.95, "collector_publish_duration_seconds_bucket"));
        s.put("decodeP95Ms", prom.quantileMs(0.95, "collector_decode_duration_seconds_bucket"));
        s.put("collectorPublishErrors", prom.scalar("sum(increase(collector_publish_errors_total" + w + "))", 0));
        s.put("haproxy5xx", prom.scalar("sum(increase(haproxy_backend_http_responses_total{proxy=\"collectors\",code=\"5xx\"}" + w + "))", 0));
        s.put("storedPerSec", prom.scalar("sum(increase(processor_events_written_total" + w + "))/" + steadySec, 0));
        s.put("storedPerSecByInstance", prom.byLabel(
                "sum by (instance) (increase(processor_events_written_total" + w + "))/" + steadySec, "instance", 0));
        s.put("batchesPerSec", prom.scalar("sum(increase(processor_batch_size_count" + w + "))/" + steadySec, 1));
        s.put("batchSizeAvg", prom.scalar("sum(increase(processor_batch_size_sum" + w + "))/sum(increase(processor_batch_size_count" + w + "))", 1));
        s.put("batchSizeMax", prom.scalar("max(max_over_time(processor_batch_size_max" + w + "))", 0));
        s.put("batchSizeDistribution", prom.bucketDistribution("processor_batch_size_bucket"));
        s.put("insertP50Ms", prom.quantileMs(0.50, "processor_batch_duration_seconds_bucket"));
        s.put("insertP95Ms", prom.quantileMs(0.95, "processor_batch_duration_seconds_bucket"));
        s.put("insertP99Ms", prom.quantileMs(0.99, "processor_batch_duration_seconds_bucket"));
        s.put("endToEndP95Ms", prom.quantileMs(0.95, "processor_end_to_end_duration_seconds_bucket"));
        s.put("endToEndP99Ms", prom.quantileMs(0.99, "processor_end_to_end_duration_seconds_bucket"));
        s.put("writeErrors", prom.scalar("sum(increase(processor_write_errors_total" + w + "))", 0));
        // Rate series from the start of the run to now (covers the drain): the peak stored rate after a backlog
        // (paused Processors, E2/E6) is the Processors' drain capacity.
        JsonNode series = prom.range(runDir, injectionStart / 1000.0 - 10, System.currentTimeMillis() / 1000.0, Map.of(
                "acceptedPerSec", "sum(rate(collector_events_accepted_total[15s]))",
                "storedPerSec", "sum(rate(processor_events_written_total[15s]))",
                "storedPerSecByInstance", "sum by (instance) (rate(processor_events_written_total[15s]))",
                "consumerReportedLag", "sum(kafka_consumer_fetch_manager_records_lag_max{topic=\"web-events.v1\"})"));
        double peak = 0;
        for (JsonNode r : series.path("storedPerSec").path("data").path("result")) {
            for (JsonNode v : r.path("values")) {
                peak = Math.max(peak, Double.parseDouble(v.get(1).asText()));
            }
        }
        s.put("storedPerSecPeak15s", fmt(peak, 0));
        prom.save(runDir.resolve("prometheus.json"));

        // --- committed group lag (lag.csv: epochMs,totalLag) ---
        List<double[]> lag = new ArrayList<>();
        Path lagFile = runDir.resolve("lag.csv");
        if (Files.exists(lagFile)) {
            for (String line : Files.readAllLines(lagFile)) {
                String[] c = line.split(",");
                if (c.length == 2 && c[0].matches("\\d+") && c[1].matches("-?\\d+")) {
                    lag.add(new double[] {Long.parseLong(c[0]), Long.parseLong(c[1])});
                }
            }
        }
        List<double[]> steadyLag = lag.stream().filter(l -> l[0] >= steadyStart && l[0] <= steadyEnd).toList();
        boolean lagOk = steadyLag.size() >= 2;
        s.put("lagSteadyFirst", lagOk ? fmt(steadyLag.get(0)[1], 0) : "?");
        s.put("lagSteadyLast", lagOk ? fmt(steadyLag.get(steadyLag.size() - 1)[1], 0) : "?");
        s.put("lagSteadyMax", lagOk ? fmt(steadyLag.stream().mapToDouble(l -> l[1]).max().orElse(0), 0) : "?");
        s.put("lagSlopePerSec", lagOk ? fmt(slopePerSec(steadyLag), 1) : "?");
        s.put("lagSamples", Integer.toString(steadyLag.size()));

        // --- Processor outage (events.csv: epochMs,event; E2 backlog / E6) ---
        Map<String, Long> events = new LinkedHashMap<>();
        Path eventsFile = runDir.resolve("events.csv");
        if (Files.exists(eventsFile)) {
            for (String line : Files.readAllLines(eventsFile)) {
                String[] c = line.split(",");
                if (c.length == 2 && c[0].matches("\\d+")) {
                    events.put(c[1].trim(), Long.parseLong(c[0]));
                }
            }
            events.forEach((k, v) -> s.put("event." + k, "+" + fmt((v - injectionStart) / 1000.0, 1) + " s"));
            Long stopped = events.get("down");
            Long ready = events.get("ready");
            if (stopped != null && ready != null) {
                s.put("outageSeconds", fmt((ready - stopped) / 1000.0, 1)); // no consumption (stop .. ready)
                double backlogMax = lag.stream().mapToDouble(l -> l[1]).max().orElse(Double.NaN);
                s.put("lagMax", fmt(backlogMax, 0));
                // Recovery: from the taken-down services being ready until committed lag is back to at most ~1 s of traffic.
                double threshold = Math.max(100, Double.parseDouble(manifest.getProperty("offeredRatePerSec")));
                lag.stream().filter(l -> l[0] >= ready && l[1] <= threshold).findFirst().ifPresent(l ->
                        s.put("recoverySeconds", fmt((l[0] - ready) / 1000.0, 0) + " (lag <= " + fmt(threshold, 0)
                                + ", sample resolution ~" + System.getProperty("loadtest.lagInterval", "12") + " s)"));
            }
        }

        // --- containers (docker-stats.csv: epochMs,name,cpu%,mem) ---
        Map<String, double[]> containers = new TreeMap<>(); // service -> {cpuSum, samples, cpuMax, memMax}
        String project = run.getProperty("project", "");
        Path stats = runDir.resolve("docker-stats.csv");
        if (Files.exists(stats)) {
            for (String line : Files.readAllLines(stats)) {
                String[] c = line.split(",");
                if (c.length < 4 || !c[0].matches("\\d+") || !c[2].matches("[0-9.]+%")) {
                    continue;
                }
                long ts = Long.parseLong(c[0]);
                if (ts < steadyStart || ts > steadyEnd) {
                    continue;
                }
                String service = c[1].replaceFirst("^" + Pattern.quote(project) + "-", "").replaceFirst("-\\d+$", "");
                double cpu = Double.parseDouble(c[2].replace("%", ""));
                double[] acc = containers.computeIfAbsent(service, k -> new double[4]);
                acc[0] += cpu;
                acc[1]++;
                acc[2] = Math.max(acc[2], cpu);
                acc[3] = Math.max(acc[3], bytes(c[3].split("/")[0].trim()));
            }
        }
        double cpuTotal = 0;
        for (Map.Entry<String, double[]> e : containers.entrySet()) {
            double[] acc = e.getValue();
            cpuTotal += acc[0] / acc[1];
            s.put("cpu." + e.getKey(), fmt(acc[0] / acc[1], 0));
            s.put("cpuMax." + e.getKey(), fmt(acc[2], 0));
            s.put("memMiB." + e.getKey(), fmt(acc[3] / (1024 * 1024), 0));
        }
        s.put("cpuContainersTotal", containers.isEmpty() ? "?" : fmt(cpuTotal, 0));

        // --- drain + oracle ---
        Path drain = runDir.resolve("drain.txt");
        Matcher dm = Pattern.compile("after (\\d+) s").matcher(Files.exists(drain) ? Files.readString(drain) : "");
        s.put("drainSeconds", dm.find() ? dm.group(1) : "?");
        Path report = runDir.resolve(Oracle.REPORT);
        if (Files.exists(report)) {
            JsonNode o = JSON.readTree(report.toFile());
            for (String k : List.of("verdict", "exactMatch", "missing", "unexpected", "physicalDuplicates")) {
                s.put("oracle." + k, o.path(k).asText("?"));
            }
        } else {
            s.put("oracle.verdict", "NOT RUN");
        }
        return s;
    }

    static String markdown(Map<String, String> s) {
        StringBuilder md = new StringBuilder();
        md.append("# Run ").append(s.get("run")).append("\n\n");
        md.append(ResultsTable.HEADER).append(ResultsTable.row(s)).append("\n\n");
        md.append("Steady interval ").append(s.get("steadyStart")).append(" .. ").append(s.get("steadyEnd"))
                .append(" (").append(s.get("steadySeconds")).append(" s). CPU in % of one core (average over the steady"
                        + " interval of docker stats samples), memory = max container usage.\n\n");
        md.append("| Key | Value |\n|---|---|\n");
        s.forEach((k, v) -> md.append("| ").append(k).append(" | ").append(v.replace("|", "\\|")).append(" |\n"));
        return md.toString();
    }

    private static double slopePerSec(List<double[]> points) {
        double n = points.size();
        double mx = points.stream().mapToDouble(p -> p[0] / 1000).sum() / n;
        double my = points.stream().mapToDouble(p -> p[1]).sum() / n;
        double num = 0;
        double den = 0;
        for (double[] p : points) {
            num += (p[0] / 1000 - mx) * (p[1] - my);
            den += (p[0] / 1000 - mx) * (p[0] / 1000 - mx);
        }
        return den == 0 ? 0 : num / den;
    }

    private static String pct(long[] sorted, double q) {
        if (sorted.length == 0) {
            return "-";
        }
        int index = (int) Math.ceil(q * sorted.length) - 1;
        return Long.toString(sorted[Math.max(0, Math.min(sorted.length - 1, index))]);
    }

    static String fmt(double value, int decimals) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return "-";
        }
        return String.format(Locale.ROOT, "%." + decimals + "f", value);
    }

    private static double bytes(String value) {
        Matcher m = Pattern.compile("([0-9.]+)\\s*([KMGT]i?B|B)").matcher(value);
        if (!m.find()) {
            return 0;
        }
        double n = Double.parseDouble(m.group(1));
        return switch (m.group(2).charAt(0)) {
            case 'K' -> n * 1024;
            case 'M' -> n * 1024 * 1024;
            case 'G' -> n * 1024 * 1024 * 1024;
            case 'T' -> n * 1024 * 1024 * 1024 * 1024;
            default -> n;
        };
    }

    static Properties properties(Path file) throws IOException {
        Properties p = new Properties();
        if (Files.exists(file)) {
            try (Reader in = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                p.load(in);
            }
        }
        return p;
    }

    private static BufferedReader gz(Path file) throws IOException {
        return new BufferedReader(new InputStreamReader(new GZIPInputStream(Files.newInputStream(file), 1 << 16),
                StandardCharsets.US_ASCII), 1 << 16);
    }

    /** Instant queries at the end of the steady interval; keeps every raw response for the run directory. */
    private static final class Prometheus {
        private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        private final String baseUrl;
        private final double time;
        private final long windowSec;
        private final ArrayNode saved = JSON.createArrayNode();

        Prometheus(String baseUrl, double time, long windowSec) {
            this.baseUrl = baseUrl;
            this.time = time;
            this.windowSec = windowSec;
        }

        JsonNode get(String path, Map<String, String> query) throws IOException, InterruptedException {
            StringBuilder url = new StringBuilder(baseUrl).append(path).append('?');
            query.forEach((k, v) -> url.append(k).append('=').append(URLEncoder.encode(v, StandardCharsets.UTF_8)).append('&'));
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url.toString()))
                    .timeout(Duration.ofSeconds(30)).GET().build(), HttpResponse.BodyHandlers.ofString());
            JsonNode body = JSON.readTree(response.body());
            if (!"success".equals(body.path("status").asText())) {
                throw new IOException("Prometheus query failed: " + query + " -> " + response.body());
            }
            return body.path("data");
        }

        JsonNode instant(String q) throws IOException, InterruptedException {
            JsonNode data = get("/api/v1/query", Map.of("query", q, "time", fmt(time, 3)));
            saved.addObject().put("query", q).put("time", fmt(time, 3)).set("data", data);
            return data.path("result");
        }

        String scalar(String q, int decimals) throws IOException, InterruptedException {
            JsonNode result = instant(q);
            return result.isEmpty() ? "-" : fmt(Double.parseDouble(result.get(0).path("value").get(1).asText()), decimals);
        }

        String byLabel(String q, String label, int decimals) throws IOException, InterruptedException {
            Map<String, String> values = new TreeMap<>();
            for (JsonNode r : instant(q)) {
                values.put(r.path("metric").path(label).asText("?"),
                        fmt(Double.parseDouble(r.path("value").get(1).asText()), decimals));
            }
            StringBuilder out = new StringBuilder();
            values.forEach((k, v) -> out.append(out.isEmpty() ? "" : " ").append(k).append('=').append(v));
            return out.isEmpty() ? "-" : out.toString();
        }

        String quantileMs(double q, String bucketSelector) throws IOException, InterruptedException {
            return scalar("histogram_quantile(" + q + ", sum by (le) (increase(" + bucketSelector + "["
                    + windowSec + "s])))*1000", 1);
        }

        /** Observations per bucket of a distribution summary with SLO buckets, e.g. "<=1:n 2-10:n ... >1000:n". */
        String bucketDistribution(String bucketMetric) throws IOException, InterruptedException {
            TreeMap<Double, Double> cumulative = new TreeMap<>();
            for (JsonNode r : instant("sum by (le) (increase(" + bucketMetric + "[" + windowSec + "s]))")) {
                String le = r.path("metric").path("le").asText();
                cumulative.put(le.equals("+Inf") ? Double.POSITIVE_INFINITY : Double.parseDouble(le),
                        Double.parseDouble(r.path("value").get(1).asText()));
            }
            StringBuilder out = new StringBuilder();
            double previousLe = 0;
            double previousCount = 0;
            for (Map.Entry<Double, Double> e : cumulative.entrySet()) {
                double count = e.getValue() - previousCount;
                String range = e.getKey().isInfinite() ? ">" + fmt(previousLe, 0)
                        : previousLe == 0 ? "<=" + fmt(e.getKey(), 0) : fmt(previousLe + 1, 0) + "-" + fmt(e.getKey(), 0);
                if (Math.round(count) > 0) {
                    out.append(out.isEmpty() ? "" : " ").append(range).append(':').append(Math.round(count));
                }
                previousLe = e.getKey();
                previousCount = e.getValue();
            }
            return out.isEmpty() ? "-" : out.toString();
        }

        JsonNode range(Path runDir, double from, double to, Map<String, String> queries) throws IOException, InterruptedException {
            var root = JSON.createObjectNode();
            for (Map.Entry<String, String> e : new TreeMap<>(queries).entrySet()) {
                root.putObject(e.getKey()).put("query", e.getValue()).set("data", get("/api/v1/query_range", Map.of(
                        "query", e.getValue(), "start", fmt(from, 3), "end", fmt(to, 3), "step", "5")));
            }
            JSON.writerWithDefaultPrettyPrinter().writeValue(runDir.resolve("prometheus-range.json").toFile(), root);
            return root;
        }

        void save(Path file) throws IOException {
            JSON.writerWithDefaultPrettyPrinter().writeValue(file.toFile(), saved);
        }
    }
}
