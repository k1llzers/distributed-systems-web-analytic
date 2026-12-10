package com.example.webanalytics.loadtest;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

/**
 * Correctness oracle of a run (docs/04 §3 "Методика" 5–6), evaluated after producers stopped and the consumer
 * group's committed lag reached 0 ({@code scripts/oracle.sh} does both steps first).
 *
 * <p>Inputs: the run's manifest ({@code dataset.properties}, {@code sites.csv}, {@code outcomes.csv.gz}) and the
 * stored events of the run's sites as TSV {@code website_id \t event_id \t raw_rows} (one line per distinct pair,
 * e.g. from {@code scripts/export-stored.sh}). Identity is {@code (website_id, event_id)}; event ids are mapped
 * back to generator indexes, so the comparison uses bitsets, not id sets in memory.
 *
 * <ul>
 *   <li>missing = accepted − stored (must be 0; unknown outcomes are not counted as losses);</li>
 *   <li>unexpected = stored − submitted (must be 0; includes a known id stored under another website);</li>
 *   <li>unrecorded = generated but without a recorded outcome ({@code manifest.properties} {@code generated}): the
 *       load generator stopped (e.g. its max duration under saturation) while the request was in flight, so the
 *       outcome is unknown — treated like an unknown outcome, never as unexpected;</li>
 *   <li>physical duplicates = raw rows − distinct stored pairs (allowed: at-least-once).</li>
 * </ul>
 *
 * <p>{@code ./gradlew :load-tests:oracle -Ploadtest.runId=<id> [-Ploadtest.stored=<tsv[.gz]>]}; exit 1 on FAIL.
 */
public final class Oracle {

    public static final String REPORT = "oracle-report.json";

    private Oracle() {
    }

    public static void main(String[] args) throws Exception {
        Params params = Params.fromSystem();
        Path runDir = params.runDir();
        Path stored = Path.of(params.get("stored", runDir.resolve("stored.tsv.gz").toString()));
        Report report = evaluate(runDir, stored);
        String json = report.toJson();
        Files.writeString(runDir.resolve(REPORT), json + "\n");
        System.out.println(json);
        System.out.println("ORACLE " + (report.pass() ? "PASS" : "FAIL") + " -> " + runDir.resolve(REPORT));
        if (!report.pass()) {
            System.exit(1);
        }
    }

    public static Report evaluate(Path runDir, Path storedTsv) throws IOException {
        DatasetSpec spec = DatasetSpec.read(runDir);
        EventGenerator generator = new EventGenerator(spec, Sites.read(runDir, spec));
        BitSet submitted = new BitSet();
        BitSet accepted = new BitSet();
        BitSet rejected = new BitSet();
        BitSet unknown = new BitSet();
        try (BufferedReader in = reader(runDir.resolve(OutcomeRecorder.FILE))) {
            in.readLine(); // header
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                String[] cols = line.split(",", 3);
                int index = Math.toIntExact(Long.parseLong(cols[0]));
                if (submitted.get(index)) {
                    throw new IOException("index recorded twice in " + OutcomeRecorder.FILE + ": " + index);
                }
                submitted.set(index);
                (switch (cols[1]) {
                    case "A" -> accepted;
                    case "R" -> rejected;
                    case "U" -> unknown;
                    default -> throw new IOException("bad outcome line: " + line);
                }).set(index);
            }
        }

        // Generated indexes [0, generated) without a recorded outcome: in flight when the generator stopped.
        long generated = submitted.length();
        Path manifest = runDir.resolve("manifest.properties");
        if (Files.exists(manifest)) {
            java.util.Properties p = new java.util.Properties();
            try (Reader r = Files.newBufferedReader(manifest, StandardCharsets.UTF_8)) {
                p.load(r);
            }
            generated = Math.max(generated, Long.parseLong(p.getProperty("generated", "0")));
        }
        BitSet unrecorded = new BitSet();
        unrecorded.set(0, Math.toIntExact(generated));
        unrecorded.andNot(submitted);

        long eventScope = EventGenerator.eventScope(spec.runId());
        BitSet stored = new BitSet();
        long rawRows = 0;
        long distinctPairs = 0;
        long unexpected = 0;
        List<String> unexpectedSamples = new ArrayList<>();
        try (BufferedReader in = reader(storedTsv)) {
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                if (line.isBlank()) {
                    continue;
                }
                String[] cols = line.split("\t");
                if (cols.length != 3) {
                    throw new IOException("expected website_id<TAB>event_id<TAB>rows, got: " + line);
                }
                UUID websiteId = UUID.fromString(cols[0]);
                UUID eventId = UUID.fromString(cols[1]);
                long rows = Long.parseLong(cols[2]);
                rawRows += rows;
                distinctPairs++;
                long index = Ids.sequence(eventId, eventScope);
                String problem = null;
                boolean known = index >= 0 && index <= Integer.MAX_VALUE
                        && (submitted.get((int) index) || unrecorded.get((int) index));
                if (!known) {
                    problem = index < 0 ? "not generated by this run" : "index " + index + " never generated/submitted";
                } else if (!generator.websiteId(index).equals(websiteId)) {
                    problem = "index " + index + " stored under another website";
                } else {
                    stored.set((int) index);
                }
                if (problem != null) {
                    unexpected++;
                    if (unexpectedSamples.size() < 10) {
                        unexpectedSamples.add(websiteId + "/" + eventId + ": " + problem);
                    }
                }
            }
        }

        BitSet missing = (BitSet) accepted.clone();
        missing.andNot(stored);
        BitSet unknownStored = (BitSet) unknown.clone();
        unknownStored.and(stored);
        BitSet unrecordedStored = (BitSet) unrecorded.clone();
        unrecordedStored.and(stored);
        BitSet rejectedStored = (BitSet) rejected.clone();
        rejectedStored.and(stored);
        List<String> missingSamples = missing.stream().limit(10)
                .mapToObj(i -> generator.websiteId(i) + "/" + generator.eventId(i) + " (index " + i + ")").toList();
        return new Report(spec.runId(), submitted.cardinality(), accepted.cardinality(), rejected.cardinality(),
                unknown.cardinality(), stored.cardinality(), rawRows, rawRows - distinctPairs,
                missing.cardinality(), unexpected, unknownStored.cardinality(),
                unknown.cardinality() - unknownStored.cardinality(), rejectedStored.cardinality(),
                unrecorded.cardinality(), unrecordedStored.cardinality(),
                stored.equals(accepted), missingSamples, unexpectedSamples);
    }

    private static BufferedReader reader(Path file) throws IOException {
        InputStream in = Files.newInputStream(file);
        if (file.toString().endsWith(".gz")) {
            in = new GZIPInputStream(in, 1 << 16);
        }
        Reader reader = new InputStreamReader(in, StandardCharsets.UTF_8);
        return new BufferedReader(reader, 1 << 16);
    }

    /**
     * @param storedLogical distinct submitted events of the run found with the expected website
     * @param unrecorded    generated, but no outcome recorded (in flight when the load generator stopped)
     * @param exactMatch    stored set equals accepted set (expected for a run without unknown outcomes)
     */
    public record Report(String runId, long submitted, long accepted, long rejected, long unknown,
                         long storedLogical, long rawRows, long physicalDuplicates, long missing, long unexpected,
                         long unknownStored, long unknownNotStored, long rejectedStored,
                         long unrecorded, long unrecordedStored, boolean exactMatch,
                         List<String> missingSamples, List<String> unexpectedSamples) {

        public boolean pass() {
            return missing == 0 && unexpected == 0 && rejectedStored == 0;
        }

        public String toJson() {
            Map<String, Object> fields = new LinkedHashMap<>();
            fields.put("runId", runId);
            fields.put("verdict", pass() ? "PASS" : "FAIL");
            fields.put("submitted", submitted);
            fields.put("accepted", accepted);
            fields.put("rejected", rejected);
            fields.put("unknownOutcome", unknown);
            fields.put("storedLogical", storedLogical);
            fields.put("rawRows", rawRows);
            fields.put("physicalDuplicates", physicalDuplicates);
            fields.put("missing", missing);
            fields.put("unexpected", unexpected);
            fields.put("unknownStored", unknownStored);
            fields.put("unknownNotStored", unknownNotStored);
            fields.put("rejectedStored", rejectedStored);
            fields.put("unrecorded", unrecorded);
            fields.put("unrecordedStored", unrecordedStored);
            fields.put("exactMatch", exactMatch);
            fields.put("missingSamples", missingSamples);
            fields.put("unexpectedSamples", unexpectedSamples);
            return fields.entrySet().stream()
                    .map(e -> "  \"" + e.getKey() + "\": " + json(e.getValue()))
                    .collect(Collectors.joining(",\n", "{\n", "\n}"));
        }

        private static String json(Object value) {
            if (value instanceof List<?> list) {
                return list.stream().map(Report::json).collect(Collectors.joining(", ", "[", "]"));
            }
            if (value instanceof String s) {
                return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
            }
            return String.valueOf(value);
        }
    }
}
