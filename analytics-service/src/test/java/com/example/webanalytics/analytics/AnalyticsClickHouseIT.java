package com.example.webanalytics.analytics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.*;
import java.time.*;
import java.util.*;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Real PG + the production S03 1x1 assets and least-privilege reader/writer, no mock JDBC. */
@Tag("integration")
@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
class AnalyticsClickHouseIT {
    // Reuse the existing S03 fixture definition, never its test data or an external container.
    @Container static final GenericContainer<?> CH = ClickHouseStorageIT.CH;
    @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:17.12-alpine")
            .withDatabaseName("webanalytics").withUsername("webanalytics").withPassword("s04-test-pg");
    static final UUID A = id(101), B = id(102), C = id(103), UNKNOWN = id(104);
    static final String FROM = "2026-12-01T10:00:00Z", TO = "2026-12-01T11:00:00Z";
    static final String PASSWORD = "s03-test-service";

    @DynamicPropertySource static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PG::getJdbcUrl);
        registry.add("spring.datasource.username", PG::getUsername);
        registry.add("spring.datasource.password", PG::getPassword);
        registry.add("webanalytics.clickhouse.url", AnalyticsClickHouseIT::url);
        registry.add("webanalytics.clickhouse.user", () -> "analytics_reader");
        registry.add("webanalytics.clickhouse.password", () -> PASSWORD);
    }

    @BeforeAll static void initialize() throws Exception { ClickHouseStorageIT.initializeTwice(); }
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper mapper;
    @Autowired JdbcTemplate pg;
    @Autowired Flyway flyway;
    @Autowired ApplicationContext context;
    @Autowired ClickHouseReader reader;

    private static UUID id(int n) { return UUID.fromString(String.format("00000000-0000-4000-8000-%012d", n)); }
    private static String url() { return "jdbc:clickhouse://" + CH.getHost() + ":" + CH.getMappedPort(8123) + "/analytics"; }
    private MockHttpServletRequestBuilder query(UUID site, String endpoint, String from, String to) {
        return get("/api/v1/analytics/" + site + "/" + endpoint).param("from", from).param("to", to);
    }
    private JsonNode json(MockHttpServletRequestBuilder request) throws Exception {
        return mapper.readTree(mvc.perform(request).andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("application/json")).andReturn().getResponse().getContentAsString());
    }
    private void expect(UUID site, String endpoint, String from, String to, String expected) throws Exception {
        assertThat(json(query(site, endpoint, from, to))).isEqualTo(mapper.readTree(expected));
    }
    private void register(UUID site) {
        pg.update("INSERT INTO websites (website_id,name,domain,created_at) VALUES (?,?,?,?) ON CONFLICT DO NOTHING",
                site, "S04", site + ".example.com", OffsetDateTime.parse("2026-12-01T00:00:00Z"));
    }
    private record Event(UUID site, int event, int visitor, int session, String type, String path, String country, String time) {}
    private static Event e(UUID site, int event, int visitor, int session, String type, String path, String country, String time) {
        return new Event(site, event, visitor, session, type, path, country, time);
    }
    private static List<Event> golden() {
        // Exactly docs/04, deliberately out of order, including e2 duplicate and upper-bound e6.
        return List.of(
            e(A,5,1,3,"CLICK","/p","UA","2026-12-01T10:40:00Z"),
            e(A,6,2,2,"PAGE_VIEW","/","PL","2026-12-01T11:00:00Z"),
            e(A,3,2,2,"PAGE_VIEW","/p","PL","2026-12-01T10:10:00Z"),
            e(A,2,1,1,"PAGE_VIEW","/p","UA","2026-12-01T10:05:00Z"),
            e(B,7,1,1,"PAGE_VIEW","/","ZZ","2026-12-01T10:30:00Z"),
            e(A,4,1,1,"PURCHASE","/p","UA","2026-12-01T10:15:00Z"),
            e(A,1,1,1,"PAGE_VIEW","/","UA","2026-12-01T10:00:00Z"),
            e(A,2,1,1,"PAGE_VIEW","/p","UA","2026-12-01T10:05:00Z"));
    }
    private void insert(List<Event> events) throws Exception {
        Properties props = new Properties();
        props.setProperty("user", "analytics_writer"); props.setProperty("password", PASSWORD);
        props.setProperty("clickhouse_setting_async_insert", "0");
        props.setProperty("clickhouse_setting_distributed_foreground_insert", "1");
        props.setProperty("clickhouse_setting_skip_unavailable_shards", "0");
        props.setProperty("socket_timeout", "30000"); props.setProperty("connection_timeout", "2000"); props.setProperty("retry", "0");
        try (var connection = DriverManager.getConnection(url(), props);
             var statement = connection.prepareStatement("INSERT INTO analytics.events "
                     + "(website_id,event_id,visitor_id,session_id,event_type,page_path,country,device_type,event_time,received_at) VALUES (?,?,?,?,?,?,?,?,?,?)")) {
            statement.setQueryTimeout(30);
            for (Event event : events) {
                statement.setObject(1,event.site()); statement.setObject(2,id(event.event()));
                statement.setObject(3,id(event.visitor())); statement.setObject(4,id(event.session()));
                statement.setString(5,event.type()); statement.setString(6,event.path()); statement.setString(7,event.country());
                statement.setString(8,"UNKNOWN"); statement.setObject(9,Instant.parse(event.time()));
                // received_at differs from event_time and across replay; grouping must ignore it.
                statement.setObject(10,Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS)); statement.addBatch();
            }
            assertThat(statement.executeBatch()).hasSize(events.size());
        }
    }
    private void goldenAssertions() throws Exception {
        expect(A,"summary",FROM,TO,"""
            {"totalEvents":5,"pageViews":3,"uniqueVisitors":2,"sessions":3,"purchaseEvents":1}
            """);
        expect(A,"top-pages",FROM,TO,"""
{"items":[{"pagePath":"/p","views":2},{"pagePath":"/","views":1}]} """);
        assertThat(json(query(A,"top-pages",FROM,TO).param("limit","1")))
            .isEqualTo(mapper.readTree("""
{"items":[{"pagePath":"/p","views":2}]} """));
        expect(A,"traffic",FROM,TO,"""
{"items":[{"bucketStart":"2026-12-01T10:00:00Z","pageViews":3,"uniqueVisitors":2}]} """);
        assertThat(json(query(A,"traffic",FROM,TO).param("granularity","day"))).isEqualTo(mapper.readTree(
            """
{"items":[{"bucketStart":"2026-12-01T00:00:00Z","pageViews":3,"uniqueVisitors":2}]} """));
        expect(A,"countries",FROM,TO,"""
{"items":[{"country":"UA","views":2},{"country":"PL","views":1}]} """);
    }

    @Test void T06_T07_goldenAndWholeBatchReplayKeepLogicalResultsDespiteGrowingRawRows() throws Exception {
        register(A); register(B); register(C);
        insert(golden());
        goldenAssertions();
        try (var connection = reader.connection(); var statement = connection.prepareStatement(
                "SELECT count() FROM analytics.events WHERE website_id=? AND event_time>=? AND event_time<?")) {
            statement.setObject(1,A); statement.setObject(2,Instant.parse(FROM)); statement.setObject(3,Instant.parse(TO));
            try (var rows = statement.executeQuery()) { rows.next(); assertThat(rows.getLong(1)).isEqualTo(6); }
            insert(golden());
            try (var rows = statement.executeQuery()) { rows.next(); assertThat(rows.getLong(1)).isEqualTo(12); }
        }
        goldenAssertions();
        expect(B,"summary",FROM,TO,"""
{"totalEvents":1,"pageViews":1,"uniqueVisitors":1,"sessions":1,"purchaseEvents":0} """);
        expect(B,"countries",FROM,TO,"""
{"items":[{"country":"ZZ","views":1}]} """);
    }

    @Test void T08_unknownEvenWithOrphanEventsAndRegisteredEmptyForEveryEndpoint() throws Exception {
        register(C);
        insert(List.of(e(UNKNOWN,99,1,1,"PAGE_VIEW","/","UA",FROM)));
        for (String endpoint : List.of("summary","top-pages","traffic","countries")) {
            mvc.perform(query(UNKNOWN,endpoint,FROM,TO)).andExpect(status().isNotFound())
                .andExpect(content().json("""
{"code":"WEBSITE_NOT_FOUND","message":"Website not found","details":[]} """));
            expect(C,endpoint,FROM,TO,endpoint.equals("summary")
                ? """
{"totalEvents":0,"pageViews":0,"uniqueVisitors":0,"sessions":0,"purchaseEvents":0} """ : "{\"items\":[]}");
        }
    }

    @Test void T09_utcMidnightMillisecondsPartialBucketsOutOfOrderAndDistinctPerBucket() throws Exception {
        UUID site = id(201); register(site);
        insert(List.of(
            e(site,24,1,1,"PAGE_VIEW","/b","ZZ","2026-12-02T01:00:00Z"), // excluded upper
            e(site,23,1,1,"CLICK","/c","UA","2026-12-02T00:00:00.001Z"),
            e(site,22,2,1,"PAGE_VIEW","/a","UA","2026-12-02T00:00:00Z"),
            e(site,21,1,1,"PAGE_VIEW","/b","ZZ","2026-12-01T23:59:59.999Z"),
            e(site,20,3,1,"PAGE_VIEW","/c","PL","2026-12-01T23:59:59.998Z")));
        String from = "2026-12-01T23:59:59.999Z", to = "2026-12-02T01:00:00Z";
        expect(site,"summary",from,to,"""
{"totalEvents":3,"pageViews":2,"uniqueVisitors":2,"sessions":2,"purchaseEvents":0} """);
        expect(site,"traffic",from,to,"""
{"items":[
            {"bucketStart":"2026-12-01T23:00:00Z","pageViews":1,"uniqueVisitors":1},
            {"bucketStart":"2026-12-02T00:00:00Z","pageViews":1,"uniqueVisitors":2}]} """);
        assertThat(json(query(site,"traffic",from,to).param("granularity","day"))).isEqualTo(mapper.readTree("""
{"items":[
            {"bucketStart":"2026-12-01T00:00:00Z","pageViews":1,"uniqueVisitors":1},
            {"bucketStart":"2026-12-02T00:00:00Z","pageViews":1,"uniqueVisitors":2}]} """));
        expect(site,"top-pages",from,to,"""
{"items":[{"pagePath":"/a","views":1},{"pagePath":"/b","views":1}]} """);
        expect(site,"countries",from,to,"""
{"items":[{"country":"UA","views":1},{"country":"ZZ","views":1}]} """);
        // All-event traffic bucket with no page views is retained; never zero-fill absent buckets.
        expect(site,"traffic","2026-12-02T00:00:00.001Z",to,"""
{"items":[{"bucketStart":"2026-12-02T00:00:00Z","pageViews":0,"uniqueVisitors":1}]} """);
        // Same visitor across hours is counted once in the day, not summed from hourly distincts.
        insert(List.of(e(site,25,1,1,"CLICK","/c","UA","2026-12-02T02:00:00Z")));
        assertThat(json(query(site,"traffic","2026-12-02T00:00:00Z","2026-12-03T00:00:00Z").param("granularity","day"))
            .get("items").get(0).get("uniqueVisitors").asLong()).isEqualTo(2);
    }

    @Test void PGRemainsOnlySpringDatasourceAndFlywayOwnerAndReaderHasEffectiveBounds() throws Exception {
        assertThat(context.getBeansOfType(DataSource.class)).hasSize(1);
        assertThat(context.getBean(DataSource.class)).isInstanceOf(HikariDataSource.class);
        flyway.validate(); assertThat(flyway.info().current().getVersion().getVersion()).isEqualTo("1");
        try (var connection = reader.connection(); var statement = connection.createStatement(); var rows = statement.executeQuery(
            "SELECT currentUser(), toUInt8(getSetting('skip_unavailable_shards')), toFloat64(getSetting('max_execution_time')), "
            + "toUInt64(getSetting('max_result_rows')), toString(getSetting('result_overflow_mode')), toString(getSetting('group_by_overflow_mode'))")) {
            assertThat(rows.next()).isTrue(); assertThat(rows.getString(1)).isEqualTo("analytics_reader");
            assertThat(rows.getInt(2)).isZero(); assertThat(rows.getDouble(3)).isEqualTo(10);
            assertThat(rows.getLong(4)).isEqualTo(1000); assertThat(rows.getString(5)).isEqualTo("throw");
            assertThat(rows.getString(6)).isEqualTo("throw");
        }
    }

    @Test void sameEventIdOnDifferentSitesAndQuotedCaseSensitivePathsRemainIsolated() throws Exception {
        UUID site = id(401), other = id(402); register(site); register(other);
        insert(List.of(
            e(site,41,1,1,"PAGE_VIEW","/it's/кошик","ZZ",FROM),
            e(other,41,2,1,"PURCHASE","/other","PL",FROM),
            e(site,42,2,1,"CLICK","/A","UA",FROM)));
        expect(site,"summary",FROM,TO,"""
            {"totalEvents":2,"pageViews":1,"uniqueVisitors":2,"sessions":2,"purchaseEvents":0}
            """);
        expect(other,"summary",FROM,TO,"""
            {"totalEvents":1,"pageViews":0,"uniqueVisitors":1,"sessions":1,"purchaseEvents":1}
            """);
        assertThat(json(query(site,"top-pages",FROM,TO)).get("items").get(0).get("pagePath").asText()).isEqualTo("/it's/кошик");
    }

    @Test void pausedClickHouseReturnsBounded503ForAllEndpointsThenRecovers() throws Exception {
        UUID site = id(301); register(site);
        CH.getDockerClient().pauseContainerCmd(CH.getContainerId()).exec();
        try {
            for (String endpoint : List.of("summary","top-pages","traffic","countries")) {
                long start = System.nanoTime();
                mvc.perform(query(site,endpoint,FROM,TO)).andExpect(status().isServiceUnavailable())
                    .andExpect(content().json("""
{"code":"STORAGE_UNAVAILABLE","message":"Storage unavailable","details":[]} """));
                assertThat(Duration.ofNanos(System.nanoTime()-start)).isLessThan(Duration.ofSeconds(25));
            }
        } finally { CH.getDockerClient().unpauseContainerCmd(CH.getContainerId()).exec(); }
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
            expect(site,"summary",FROM,TO,"""
{"totalEvents":0,"pageViews":0,"uniqueVisitors":0,"sessions":0,"purchaseEvents":0} """));
    }

    @Test void postgresOutageReturns503BeforeAnyAnalyticsResult() throws Exception {
        UUID site = id(302); register(site);
        PG.getDockerClient().pauseContainerCmd(PG.getContainerId()).exec();
        try {
            for (String endpoint : List.of("summary","top-pages","traffic","countries")) {
                mvc.perform(query(site,endpoint,FROM,TO)).andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"));
            }
        } finally { PG.getDockerClient().unpauseContainerCmd(PG.getContainerId()).exec(); }
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
            expect(site,"summary",FROM,TO,"""
{"totalEvents":0,"pageViews":0,"uniqueVisitors":0,"sessions":0,"purchaseEvents":0} """));
    }
}
