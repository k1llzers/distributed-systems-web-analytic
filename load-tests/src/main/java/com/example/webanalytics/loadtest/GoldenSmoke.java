package com.example.webanalytics.loadtest;

import com.example.webanalytics.contracts.WebEventJsonMapper;
import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * End-to-end smoke on a running stack (docs/04 §1 "Golden dataset", T06–T08 through the real pipeline):
 * register sites A, B, C via the Website API, send the golden events through HAProxy in shuffled order and both
 * formats — e2 twice with the same eventId (client retry, T07) — then poll the four analytics endpoints until they
 * return exactly the documented values (bounded deadline, no fixed sleep). Exit code 1 with the actual responses
 * on mismatch.
 *
 * <p>{@code ./gradlew :load-tests:goldenSmoke [-Ploadtest.baseUrl=...] [-Ploadtest.analyticsUrl=...]
 * [-Ploadtest.deadline=PT60S]}
 */
public final class GoldenSmoke {

    private static final Pattern WEBSITE_ID = Pattern.compile("\"websiteId\"\\s*:\\s*\"([0-9a-f-]{36})\"");
    private static final String FROM = "2026-12-01T10:00:00Z";
    private static final String TO = "2026-12-01T11:00:00Z";

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final URI ingest;
    private final URI analytics;

    private GoldenSmoke(URI ingest, URI analytics) {
        this.ingest = ingest;
        this.analytics = analytics;
    }

    public static void main(String[] args) throws Exception {
        Params params = Params.fromSystem();
        GoldenSmoke smoke = new GoldenSmoke(URI.create(params.get("baseUrl", "http://127.0.0.1:8080")),
                URI.create(params.get("analyticsUrl", "http://127.0.0.1:8081")));
        boolean ok = smoke.run(Duration.parse(params.get("deadline", "PT60S")));
        System.out.println(ok ? "GOLDEN SMOKE PASS" : "GOLDEN SMOKE FAIL");
        System.exit(ok ? 0 : 1);
    }

    private boolean run(Duration deadline) throws Exception {
        String suffix = Long.toString(System.currentTimeMillis(), 36);
        UUID a = register("Golden A", "a-" + suffix + ".golden.example");
        UUID b = register("Golden B", "b-" + suffix + ".golden.example");
        UUID c = register("Golden C", "c-" + suffix + ".golden.example");
        System.out.printf("registered A=%s B=%s C=%s%n", a, b, c);

        long scope = Ids.hash("golden", suffix);
        UUID v1 = Ids.uuid(scope, 1001);
        UUID v2 = Ids.uuid(scope, 1002);
        UUID s1 = Ids.uuid(scope, 2001);
        UUID s2 = Ids.uuid(scope, 2002);
        UUID s3 = Ids.uuid(scope, 2003);
        // docs/04 golden dataset; "ZZ" for B is sent explicitly.
        WebEvent e1 = event(scope, 1, a, v1, s1, EventType.PAGE_VIEW, "/", "UA", "10:00");
        WebEvent e2 = event(scope, 2, a, v1, s1, EventType.PAGE_VIEW, "/p", "UA", "10:05");
        WebEvent e3 = event(scope, 3, a, v2, s2, EventType.PAGE_VIEW, "/p", "PL", "10:10");
        WebEvent e4 = event(scope, 4, a, v1, s1, EventType.PURCHASE, "/p", "UA", "10:15");
        WebEvent e5 = event(scope, 5, a, v1, s3, EventType.CLICK, "/p", "UA", "10:40");
        WebEvent e6 = event(scope, 6, a, v2, s2, EventType.PAGE_VIEW, "/", "PL", "11:00");
        WebEvent e7 = event(scope, 7, b, v1, s1, EventType.PAGE_VIEW, "/", "ZZ", "10:30");

        // Shuffled order, both formats; e2 is retried with the same eventId in the other format.
        record Send(WebEvent event, boolean protobuf, String label) {
        }
        List<Send> sends = List.of(new Send(e6, false, "e6"), new Send(e3, true, "e3"), new Send(e2, false, "e2"),
                new Send(e7, true, "e7"), new Send(e5, false, "e5"), new Send(e1, true, "e1"),
                new Send(e4, false, "e4"), new Send(e2, true, "e2 retry (same eventId)"));
        for (Send send : sends) {
            int status = post(send.event(), send.protobuf());
            System.out.printf("POST %-24s %-8s -> %d%n", send.label(), send.protobuf() ? "protobuf" : "json", status);
            if (status != 202) {
                return false;
            }
        }

        String window = "?from=" + FROM + "&to=" + TO;
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put(a + "/summary" + window,
                "{\"totalEvents\":5,\"pageViews\":3,\"uniqueVisitors\":2,\"sessions\":3,\"purchaseEvents\":1}");
        expected.put(a + "/top-pages" + window + "&limit=10",
                "{\"items\":[{\"pagePath\":\"/p\",\"views\":2},{\"pagePath\":\"/\",\"views\":1}]}");
        expected.put(a + "/traffic" + window + "&granularity=hour",
                "{\"items\":[{\"bucketStart\":\"2026-12-01T10:00:00Z\",\"pageViews\":3,\"uniqueVisitors\":2}]}");
        expected.put(a + "/traffic" + window + "&granularity=day",
                "{\"items\":[{\"bucketStart\":\"2026-12-01T00:00:00Z\",\"pageViews\":3,\"uniqueVisitors\":2}]}");
        expected.put(a + "/countries" + window,
                "{\"items\":[{\"country\":\"UA\",\"views\":2},{\"country\":\"PL\",\"views\":1}]}");
        expected.put(b + "/summary" + window,
                "{\"totalEvents\":1,\"pageViews\":1,\"uniqueVisitors\":1,\"sessions\":1,\"purchaseEvents\":0}");
        expected.put(c + "/summary" + window,
                "{\"totalEvents\":0,\"pageViews\":0,\"uniqueVisitors\":0,\"sessions\":0,\"purchaseEvents\":0}");
        expected.put(c + "/top-pages" + window, "{\"items\":[]}");

        Instant start = Instant.now();
        Instant until = start.plus(deadline);
        Map<String, String> actual = new LinkedHashMap<>();
        while (true) {
            actual.clear();
            for (String path : expected.keySet()) {
                actual.put(path, get("/api/v1/analytics/" + path));
            }
            if (actual.equals(expected) || Instant.now().isAfter(until)) {
                break;
            }
            Thread.sleep(1000); // polling interval until the pipeline has stored the events
        }
        int unknown = status("/api/v1/analytics/" + UUID.randomUUID() + "/summary" + window);
        boolean ok = actual.equals(expected) && unknown == 404;
        System.out.printf("analytics %s after %d ms; unknown site -> %d%n", ok ? "matched" : "DID NOT match",
                Duration.between(start, Instant.now()).toMillis(), unknown);
        for (Map.Entry<String, String> entry : expected.entrySet()) {
            String got = actual.get(entry.getKey());
            String name = entry.getKey().replace(a.toString(), "A").replace(b.toString(), "B")
                    .replace(c.toString(), "C").replace(window, "");
            System.out.printf("  %-4s %-36s %s%n", got.equals(entry.getValue()) ? "OK" : "DIFF", name,
                    got.equals(entry.getValue()) ? got : got + "  expected " + entry.getValue());
        }
        return ok;
    }

    private static WebEvent event(long scope, int n, UUID site, UUID visitor, UUID session, EventType type,
                                  String path, String country, String hhmm) {
        return WebEvent.newBuilder()
                .setEventId(Ids.uuid(scope, n).toString())
                .setWebsiteId(site.toString())
                .setVisitorId(visitor.toString())
                .setSessionId(session.toString())
                .setEventType(type)
                .setPagePath(path)
                .setCountry(country)
                .setDeviceType(DeviceType.DESKTOP)
                .setTimestampMs(Instant.parse("2026-12-01T" + hhmm + ":00Z").toEpochMilli())
                .build();
    }

    private UUID register(String name, String domain) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(analytics.resolve("/api/v1/websites"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"name\":\"" + name + "\",\"domain\":\"" + domain + "\"}"))
                .build(), HttpResponse.BodyHandlers.ofString());
        Matcher id = WEBSITE_ID.matcher(response.body());
        if (response.statusCode() != 201 || !id.find()) {
            throw new IllegalStateException("register " + domain + " -> HTTP " + response.statusCode());
        }
        return UUID.fromString(id.group(1));
    }

    private int post(WebEvent event, boolean protobuf) throws Exception {
        return http.send(HttpRequest.newBuilder(ingest.resolve("/api/v1/events"))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", protobuf ? "application/x-protobuf" : "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        protobuf ? event.toByteArray() : WebEventJsonMapper.encode(event)))
                .build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private String get(String path) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(analytics.resolve(path))
                .timeout(Duration.ofSeconds(15)).build(), HttpResponse.BodyHandlers.ofString());
        return response.statusCode() == 200 ? response.body() : "HTTP " + response.statusCode() + " " + response.body();
    }

    private int status(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(analytics.resolve(path)).timeout(Duration.ofSeconds(15)).build(),
                HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
