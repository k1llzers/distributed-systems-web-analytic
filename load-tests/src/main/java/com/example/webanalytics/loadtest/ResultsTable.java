package com.example.webanalytics.loadtest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Results table in the docs/04 format from the {@code summary.properties} of several runs, plus — for runs that
 * differ only by a trailing {@code -r<N>} (repetitions) — a median row with the min..max spread.
 *
 * <p>{@code ./gradlew :load-tests:resultsTable -Ploadtest.runs=e1-c1-r1,e1-c1-r2,... [-Ploadtest.out=<file.md>]};
 * {@code runs} may also be a prefix ending in {@code *} (e.g. {@code e1-*}).
 */
public final class ResultsTable {

    static final String HEADER = """
            | Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) \
            | Drain s | Missing | CPU % of a core (steady avg) | Notes |
            |---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
            """;

    private ResultsTable() {
    }

    public static void main(String[] args) throws IOException {
        Params params = Params.fromSystem();
        Path runsDir = Path.of(params.get("runsDir", "build/runs")).toAbsolutePath().normalize();
        List<Map<String, String>> runs = new ArrayList<>();
        for (String id : expand(runsDir, params.require("runs"))) {
            Properties p = RunSummary.properties(runsDir.resolve(id).resolve(RunSummary.PROPERTIES));
            if (p.isEmpty()) {
                throw new IOException("no " + RunSummary.PROPERTIES + " in run " + id + " (run :load-tests:runSummary)");
            }
            Map<String, String> m = new LinkedHashMap<>();
            p.stringPropertyNames().forEach(k -> m.put(k, p.getProperty(k)));
            runs.add(m);
        }
        String table = table(runs);
        String out = params.get("out", "");
        if (!out.isEmpty()) {
            Path file = runsDir.resolve(out).normalize();
            Files.writeString(file, table);
        }
        System.out.print(table);
    }

    static String table(List<Map<String, String>> runs) {
        StringBuilder md = new StringBuilder(HEADER);
        Map<String, List<Map<String, String>>> groups = new LinkedHashMap<>();
        for (Map<String, String> r : runs) {
            md.append(row(r)).append('\n');
            groups.computeIfAbsent(r.get("run").replaceFirst("-r\\d+$", ""), k -> new ArrayList<>()).add(r);
        }
        groups.forEach((group, members) -> {
            if (members.size() > 1) {
                md.append(medianRow(group, members)).append('\n');
            }
        });
        return md.toString();
    }

    static String row(Map<String, String> s) {
        String lag = s.getOrDefault("lagSteadyFirst", "?") + "→" + s.getOrDefault("lagSteadyLast", "?")
                + " (max " + s.getOrDefault("lagSteadyMax", "?") + ", " + s.getOrDefault("lagSlopePerSec", "?") + "/s)";
        String oracle = s.getOrDefault("oracle.verdict", "?");
        String missing = s.getOrDefault("oracle.missing", "?") + ("PASS".equals(oracle) ? "" : " (oracle " + oracle + ")");
        return "| " + String.join(" | ", s.get("run"), s.getOrDefault("topology", "?"), s.getOrDefault("format", "?"),
                s.get("offeredPerSec"), s.get("acceptedPerSec"), s.get("clientP95Ms"), s.get("clientP99Ms"),
                s.get("errorsPct"), s.getOrDefault("storedPerSec", "?"), lag, s.getOrDefault("drainSeconds", "?"),
                missing, cpu(s), s.getOrDefault("notes", "")) + " |";
    }

    /** "HAProxy 12, coll 80+78, Kafka 40, proc 20+19, CH 30; gen 1.1 cores, host 35%". */
    private static String cpu(Map<String, String> s) {
        StringBuilder out = new StringBuilder();
        role(out, s, "HAProxy", "haproxy");
        role(out, s, "coll", "collector-1", "collector-2");
        role(out, s, "Kafka", "kafka");
        role(out, s, "proc", "processor-1", "processor-2");
        role(out, s, "CH", "clickhouse-1", "clickhouse-2");
        return out + "; gen " + s.getOrDefault("loadGenCores", "?") + " cores, host " + s.getOrDefault("hostCpuPct", "?") + "%";
    }

    private static void role(StringBuilder out, Map<String, String> s, String label, String... services) {
        List<String> values = Arrays.stream(services).map(x -> s.get("cpu." + x)).filter(v -> v != null).toList();
        if (!values.isEmpty()) {
            out.append(out.isEmpty() ? "" : ", ").append(label).append(' ').append(String.join("+", values));
        }
    }

    private static String medianRow(String group, List<Map<String, String>> members) {
        Function<String, String> m = key -> {
            double[] v = members.stream().map(r -> r.get(key)).filter(x -> x != null && x.matches("-?[0-9.]+"))
                    .mapToDouble(Double::parseDouble).sorted().toArray();
            if (v.length == 0) {
                return "?";
            }
            double median = v.length % 2 == 1 ? v[v.length / 2] : (v[v.length / 2 - 1] + v[v.length / 2]) / 2;
            int decimals = key.equals("errorsPct") ? 2 : 0;
            return "**" + RunSummary.fmt(median, decimals) + "** (" + RunSummary.fmt(v[0], decimals) + "–"
                    + RunSummary.fmt(v[v.length - 1], decimals) + ")";
        };
        Map<String, String> first = members.get(0);
        long passed = members.stream().filter(r -> "PASS".equals(r.get("oracle.verdict"))).count();
        return "| " + String.join(" | ", "**" + group + "** median of " + members.size(), first.getOrDefault("topology", "?"),
                first.getOrDefault("format", "?"), first.get("offeredPerSec"), m.apply("acceptedPerSec"),
                m.apply("clientP95Ms"), m.apply("clientP99Ms"), m.apply("errorsPct"), m.apply("storedPerSec"),
                "slope " + m.apply("lagSlopePerSec") + "/s", m.apply("drainSeconds"), m.apply("oracle.missing"),
                "gen " + m.apply("loadGenCores") + " cores", "oracle PASS " + passed + "/" + members.size()) + " |";
    }

    private static List<String> expand(Path runsDir, String spec) throws IOException {
        List<String> ids = new ArrayList<>();
        for (String part : spec.split(",")) {
            String p = part.trim();
            if (p.endsWith("*")) {
                String prefix = p.substring(0, p.length() - 1);
                try (Stream<Path> dirs = Files.list(runsDir)) {
                    dirs.map(d -> d.getFileName().toString()).filter(n -> n.startsWith(prefix))
                            .filter(n -> Files.exists(runsDir.resolve(n).resolve(RunSummary.PROPERTIES)))
                            .sorted().forEach(ids::add);
                }
            } else if (!p.isEmpty()) {
                ids.add(p);
            }
        }
        return ids;
    }
}
