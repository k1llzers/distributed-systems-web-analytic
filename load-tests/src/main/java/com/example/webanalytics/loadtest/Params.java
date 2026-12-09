package com.example.webanalytics.loadtest;

import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;

/**
 * Run parameters from {@code loadtest.*} system properties. The Gradle build forwards every
 * {@code -Ploadtest.<name>=<value>} to the Gatling and helper JVMs as such a property.
 */
public final class Params {

    public static final String PREFIX = "loadtest.";

    private final Function<String, String> source;

    public Params(Function<String, String> source) {
        this.source = source;
    }

    public static Params fromSystem() {
        Properties system = System.getProperties();
        return new Params(name -> system.getProperty(PREFIX + name));
    }

    public static Params of(Map<String, String> values) {
        return new Params(values::get);
    }

    public String get(String name, String defaultValue) {
        String value = source.apply(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    public String require(String name) {
        String value = get(name, null);
        if (value == null) {
            throw new IllegalArgumentException("missing parameter -P" + PREFIX + name);
        }
        return value;
    }

    public int getInt(String name, int defaultValue) {
        return Integer.parseInt(get(name, Integer.toString(defaultValue)));
    }

    public long getLong(String name, long defaultValue) {
        return Long.parseLong(get(name, Long.toString(defaultValue)));
    }

    public double getDouble(String name, double defaultValue) {
        return Double.parseDouble(get(name, Double.toString(defaultValue)));
    }

    /** {@code <runsDir>/<runId>}; runsDir defaults to {@code load-tests/build/runs} (set by the build). */
    public Path runDir() {
        return Path.of(get("runsDir", "build/runs")).resolve(require("runId")).toAbsolutePath().normalize();
    }
}
