package com.example.webanalytics.loadtest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import com.example.webanalytics.contracts.WebEventCodec;
import com.example.webanalytics.contracts.WebEventJsonMapper;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EventGeneratorTest {

    private static final Instant NOW = Instant.parse("2026-12-10T12:34:56Z");

    static DatasetSpec spec(String runId, DatasetSpec.Distribution distribution) {
        return DatasetSpec.fromParams(Params.of(Map.of("runId", runId, "distribution", distribution.name())), NOW);
    }

    static EventGenerator generator(DatasetSpec spec) {
        return new EventGenerator(spec, Sites.offline(spec));
    }

    @Test
    void defaultsFollowDocs04() {
        DatasetSpec spec = spec("r1", DatasetSpec.Distribution.UNIFORM);
        assertThat(spec.sites()).isEqualTo(100);
        assertThat(spec.visitorsPerSite()).isEqualTo(1000);
        assertThat(spec.windowStart()).isEqualTo(Instant.parse("2026-12-10T11:00:00Z"));
        assertThat(spec.window()).isEqualTo(Duration.ofHours(1));
        assertThat(EventGenerator.PAGES).hasSize(20).doesNotHaveDuplicates();
    }

    @Test
    void deterministicPerIndex_sameLogicalDatasetAcrossRuns_idsScopedByRun() {
        EventGenerator a = generator(spec("run-a", DatasetSpec.Distribution.UNIFORM));
        EventGenerator a2 = generator(spec("run-a", DatasetSpec.Distribution.UNIFORM));
        EventGenerator b = generator(spec("run-b", DatasetSpec.Distribution.UNIFORM));
        for (long i : new long[] {0, 1, 17, 99_999, 5_000_000}) {
            assertThat(a.event(i)).isEqualTo(a2.event(i));
            WebEvent ea = a.event(i);
            WebEvent eb = b.event(i);
            assertThat(eb.getEventId()).isNotEqualTo(ea.getEventId());
            assertThat(eb.getWebsiteId()).isNotEqualTo(ea.getWebsiteId());
            // Same logical content (site index, type, path, country, device, timestamp) in both runs.
            assertThat(b.siteIndex(i)).isEqualTo(a.siteIndex(i));
            assertThat(eb.toBuilder().clearEventId().clearWebsiteId().clearVisitorId().clearSessionId().build())
                    .isEqualTo(ea.toBuilder().clearEventId().clearWebsiteId().clearVisitorId().clearSessionId().build());
        }
    }

    @Test
    void eventIdMapsBackToIndex_foreignIdsAreRejected() {
        EventGenerator generator = generator(spec("run-a", DatasetSpec.Distribution.UNIFORM));
        long scope = EventGenerator.eventScope("run-a");
        for (long i : new long[] {0, 1, 123_456_789L, (1L << 62) - 1}) {
            assertThat(Ids.sequence(generator.eventId(i), scope)).isEqualTo(i);
        }
        assertThat(Ids.sequence(generator.eventId(5), EventGenerator.eventScope("run-b"))).isEqualTo(-1);
        assertThat(Ids.sequence(UUID.randomUUID(), scope)).isEqualTo(-1);
        assertThat(generator.eventId(0).version()).isEqualTo(4);
        assertThat(generator.eventId(0).variant()).isEqualTo(2);
    }

    @Test
    void everyEventIsValid_andJsonAndProtobufDecodeToTheSameCanonicalEvent() {
        DatasetSpec spec = spec("valid", DatasetSpec.Distribution.HOT_SITE);
        EventGenerator generator = generator(spec);
        WebEventCodec codec = new WebEventCodec(Clock.fixed(NOW, ZoneOffset.UTC));
        Instant windowEnd = spec.windowStart().plus(spec.window());
        for (long i = 0; i < 5_000; i++) {
            WebEvent event = generator.event(i);
            WebEvent fromJson = codec.decodeJson(WebEventJsonMapper.encode(event));
            WebEvent fromProtobuf = codec.decodeProtobuf(event.toByteArray());
            assertThat(fromJson).isEqualTo(event).isEqualTo(fromProtobuf);
            assertThat(Instant.ofEpochMilli(event.getTimestampMs())).isBetween(spec.windowStart(), windowEnd);
            assertThat(event.getEventId()).isEqualTo(event.getEventId().toLowerCase());
        }
    }

    @Test
    void distributionMatchesDefaults() {
        int n = 200_000;
        EventGenerator uniform = generator(spec("dist", DatasetSpec.Distribution.UNIFORM));
        Map<EventType, Integer> types = new HashMap<>();
        Set<String> pages = new HashSet<>();
        Set<String> visitorsOfSite0 = new HashSet<>();
        int[] perSite = new int[100];
        for (long i = 0; i < n; i++) {
            WebEvent event = uniform.event(i);
            types.merge(event.getEventType(), 1, Integer::sum);
            pages.add(event.getPagePath());
            int site = uniform.siteIndex(i);
            perSite[site]++;
            if (site == 0) {
                visitorsOfSite0.add(event.getVisitorId());
            }
        }
        assertThat(types.get(EventType.PAGE_VIEW) / (double) n).isCloseTo(0.90, within(0.005));
        assertThat(types.get(EventType.CLICK) / (double) n).isCloseTo(0.05, within(0.003));
        assertThat((types.get(EventType.SESSION_START) + types.get(EventType.SESSION_END)) / (double) n)
                .isCloseTo(0.03, within(0.003));
        assertThat(types.get(EventType.PURCHASE) / (double) n).isCloseTo(0.02, within(0.002));
        assertThat(pages).hasSize(20);
        assertThat(visitorsOfSite0).hasSizeGreaterThan(800).hasSizeLessThanOrEqualTo(1000);
        for (int count : perSite) {
            assertThat(count).isBetween(1700, 2300); // 2000 expected per site
        }

        EventGenerator hot = generator(spec("dist", DatasetSpec.Distribution.HOT_SITE));
        int hotCount = 0;
        for (long i = 0; i < n; i++) {
            hotCount += hot.siteIndex(i) == 0 ? 1 : 0;
        }
        assertThat(hotCount / (double) n).isCloseTo(0.80, within(0.005));
    }

    @Test
    void sessionIsTheVisitorsTimeBucket() {
        EventGenerator generator = generator(spec("sessions", DatasetSpec.Distribution.UNIFORM));
        Map<String, Set<String>> sessionsByVisitor = new HashMap<>();
        for (long i = 0; i < 100_000; i++) {
            WebEvent e = generator.event(i);
            sessionsByVisitor.computeIfAbsent(e.getWebsiteId() + "/" + e.getVisitorId(), k -> new HashSet<>())
                    .add(e.getSessionId());
        }
        // 1-hour window, 30-minute sessions → at most 2 sessions per visitor, and some visitors have 2.
        assertThat(sessionsByVisitor.values()).allSatisfy(s -> assertThat(s).hasSizeBetween(1, 2));
        assertThat(sessionsByVisitor.values().stream().anyMatch(s -> s.size() == 2)).isTrue();
    }

    @Test
    void datasetAndSitesRoundTrip(@TempDir Path dir) throws Exception {
        DatasetSpec spec = spec("round-trip", DatasetSpec.Distribution.HOT_SITE);
        Sites sites = Sites.offline(spec);
        spec.write(dir);
        sites.write(dir);
        assertThat(DatasetSpec.read(dir)).isEqualTo(spec);
        assertThat(Sites.read(dir, spec)).isEqualTo(sites);
        assertThat(sites.domains().get(7)).isEqualTo("s7.round-trip.loadtest.example");
    }
}
