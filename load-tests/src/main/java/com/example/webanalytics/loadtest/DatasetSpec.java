package com.example.webanalytics.loadtest;

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Properties;

/**
 * Everything that determines the generated events of one run (docs/04 §2). Stored as
 * {@code dataset.properties} in the run directory when the sites are set up; the simulation and the oracle
 * read it back, so an event is regenerated identically from its index.
 *
 * <p>The logical dataset (site/visitor/session choice, type, path, country, device, timestamp offset) depends
 * only on {@code seed} and the event index; ids are additionally scoped by {@code runId}. Two runs with the same
 * seed and parameters therefore send the same logical events with different ids (e.g. JSON vs Protobuf in E3).
 */
public record DatasetSpec(
        String runId,
        long seed,
        int sites,
        int visitorsPerSite,
        Distribution distribution,
        double hotSiteShare,
        Instant windowStart,
        Duration window,
        Duration sessionLength) {

    public static final String FILE = "dataset.properties";

    public enum Distribution { UNIFORM, HOT_SITE }

    public DatasetSpec {
        if (runId == null || !runId.matches("[a-z0-9][a-z0-9-]{0,39}")) {
            throw new IllegalArgumentException("runId must match [a-z0-9][a-z0-9-]{0,39}: " + runId);
        }
        if (sites < 1 || (distribution == Distribution.HOT_SITE && sites < 2)) {
            throw new IllegalArgumentException("sites: " + sites);
        }
        if (visitorsPerSite < 1 || hotSiteShare <= 0 || hotSiteShare >= 1) {
            throw new IllegalArgumentException("visitorsPerSite/hotSiteShare");
        }
        if (window.isNegative() || window.isZero() || sessionLength.isNegative() || sessionLength.isZero()) {
            throw new IllegalArgumentException("window/sessionLength must be positive");
        }
    }

    /** Defaults of docs/04 §2 for the given run: 100 sites, 1000 visitors/site, a 1-hour window in the past. */
    public static DatasetSpec fromParams(Params params, Instant now) {
        Instant defaultStart = now.truncatedTo(ChronoUnit.HOURS).minus(1, ChronoUnit.HOURS);
        return new DatasetSpec(
                params.require("runId"),
                params.getLong("seed", 42),
                params.getInt("sites", 100),
                params.getInt("visitorsPerSite", 1000),
                Distribution.valueOf(params.get("distribution", "uniform").toUpperCase().replace('-', '_')),
                params.getDouble("hotSiteShare", 0.8),
                Instant.parse(params.get("windowStart", defaultStart.toString())),
                Duration.parse(params.get("window", "PT1H")),
                Duration.parse(params.get("sessionLength", "PT30M")));
    }

    public void write(Path runDir) throws IOException {
        Properties p = new Properties();
        p.setProperty("runId", runId);
        p.setProperty("seed", Long.toString(seed));
        p.setProperty("sites", Integer.toString(sites));
        p.setProperty("visitorsPerSite", Integer.toString(visitorsPerSite));
        p.setProperty("distribution", distribution.name());
        p.setProperty("hotSiteShare", Double.toString(hotSiteShare));
        p.setProperty("windowStart", windowStart.toString());
        p.setProperty("window", window.toString());
        p.setProperty("sessionLength", sessionLength.toString());
        Files.createDirectories(runDir);
        try (Writer out = Files.newBufferedWriter(runDir.resolve(FILE), StandardCharsets.UTF_8)) {
            p.store(out, "Dataset of run " + runId + " (load-tests DatasetSpec)");
        }
    }

    public static DatasetSpec read(Path runDir) throws IOException {
        Properties p = new Properties();
        try (Reader in = Files.newBufferedReader(runDir.resolve(FILE), StandardCharsets.UTF_8)) {
            p.load(in);
        }
        return new DatasetSpec(
                p.getProperty("runId"),
                Long.parseLong(p.getProperty("seed")),
                Integer.parseInt(p.getProperty("sites")),
                Integer.parseInt(p.getProperty("visitorsPerSite")),
                Distribution.valueOf(p.getProperty("distribution")),
                Double.parseDouble(p.getProperty("hotSiteShare")),
                Instant.parse(p.getProperty("windowStart")),
                Duration.parse(p.getProperty("window")),
                Duration.parse(p.getProperty("sessionLength")));
    }
}
