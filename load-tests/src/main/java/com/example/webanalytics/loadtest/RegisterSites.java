package com.example.webanalytics.loadtest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Setup step of a run, outside the measured interval (docs/04 §2): writes {@code dataset.properties} and registers
 * {@code sites} websites through the Website API ({@code POST /api/v1/websites}), saving their ids in
 * {@code sites.csv}. With {@code -Ploadtest.offline=true} no API is called and deterministic site ids are used
 * instead (Collector/Processor-only runs; analytics would answer 404 for such sites).
 *
 * <p>{@code ./gradlew :load-tests:registerSites -Ploadtest.runId=<id> [-Ploadtest.sites=100 ...]}
 */
public final class RegisterSites {

    private static final Pattern WEBSITE_ID = Pattern.compile("\"websiteId\"\\s*:\\s*\"([0-9a-f-]{36})\"");

    private RegisterSites() {
    }

    public static void main(String[] args) throws Exception {
        Params params = Params.fromSystem();
        DatasetSpec spec = DatasetSpec.fromParams(params, Instant.now());
        Path runDir = params.runDir();
        if (Files.exists(runDir.resolve(Sites.FILE))) {
            throw new IllegalStateException(runDir + " already has " + Sites.FILE + ": use a new runId");
        }
        Sites sites = Boolean.parseBoolean(params.get("offline", "false"))
                ? Sites.offline(spec)
                : register(spec, URI.create(params.get("analyticsUrl", "http://127.0.0.1:8081")));
        spec.write(runDir);
        sites.write(runDir);
        System.out.printf("run %s: %d sites (%s), window [%s, %s), seed %d, distribution %s -> %s%n",
                spec.runId(), spec.sites(), params.get("offline", "false").equals("true") ? "offline" : "registered",
                spec.windowStart(), spec.windowStart().plus(spec.window()), spec.seed(), spec.distribution(), runDir);
    }

    static Sites register(DatasetSpec spec, URI analytics) throws Exception {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        List<UUID> ids = new ArrayList<>();
        List<String> domains = new ArrayList<>();
        for (int i = 0; i < spec.sites(); i++) {
            String domain = Sites.domain(spec.runId(), i);
            String body = "{\"name\":\"Load test site " + i + "\",\"domain\":\"" + domain + "\"}";
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(analytics.resolve("/api/v1/websites"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build(), HttpResponse.BodyHandlers.ofString());
            Matcher id = WEBSITE_ID.matcher(response.body());
            if (response.statusCode() != 201 || !id.find()) {
                throw new IllegalStateException("registering " + domain + " -> HTTP " + response.statusCode()
                        + (response.statusCode() == 409 ? " (domain exists: use a new runId)" : ""));
            }
            ids.add(UUID.fromString(id.group(1)));
            domains.add(domain);
        }
        return new Sites(ids, domains);
    }
}
