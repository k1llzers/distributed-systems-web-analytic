package com.example.webanalytics.loadtest;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** {@code sites.csv} of a run: {@code index,websiteId,domain}; index i is site i of the {@link DatasetSpec}. */
public record Sites(List<UUID> websiteIds, List<String> domains) {

    public static final String FILE = "sites.csv";

    public static String domain(String runId, int index) {
        // Valid lowercase ASCII hostname (docs/01 §1); runId already matches [a-z0-9-].
        return "s" + index + "." + runId + ".loadtest.example";
    }

    /** Deterministic site ids for runs that do not register sites (Collector-only smoke: no analytics). */
    public static Sites offline(DatasetSpec spec) {
        List<UUID> ids = new ArrayList<>();
        List<String> domains = new ArrayList<>();
        long scope = Ids.hash("site", spec.runId());
        for (int i = 0; i < spec.sites(); i++) {
            ids.add(Ids.uuid(scope, i));
            domains.add(domain(spec.runId(), i));
        }
        return new Sites(ids, domains);
    }

    public void write(Path runDir) throws IOException {
        try (BufferedWriter out = Files.newBufferedWriter(runDir.resolve(FILE), StandardCharsets.UTF_8)) {
            out.write("index,websiteId,domain\n");
            for (int i = 0; i < websiteIds.size(); i++) {
                out.write(i + "," + websiteIds.get(i) + "," + domains.get(i) + "\n");
            }
        }
    }

    public static Sites read(Path runDir, DatasetSpec spec) throws IOException {
        List<String> lines = Files.readAllLines(runDir.resolve(FILE), StandardCharsets.UTF_8);
        List<UUID> ids = new ArrayList<>();
        List<String> domains = new ArrayList<>();
        for (String line : lines.subList(1, lines.size())) {
            if (line.isBlank()) {
                continue;
            }
            String[] cols = line.split(",", -1);
            if (Integer.parseInt(cols[0]) != ids.size()) {
                throw new IOException(FILE + ": indexes must be 0..n-1 in order, got " + cols[0]);
            }
            ids.add(UUID.fromString(cols[1]));
            domains.add(cols[2]);
        }
        if (ids.size() != spec.sites()) {
            throw new IOException(FILE + " has " + ids.size() + " sites, dataset expects " + spec.sites());
        }
        return new Sites(List.copyOf(ids), List.copyOf(domains));
    }
}
