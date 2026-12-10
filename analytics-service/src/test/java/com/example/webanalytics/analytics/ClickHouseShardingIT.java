package com.example.webanalytics.analytics;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import java.nio.file.Path;
import java.sql.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.*;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;

/** S05: real production 2x1 assets, independent local-table evidence, no Processor imitation. */
@Tag("integration")
@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
class ClickHouseShardingIT {
    static final Path ASSETS = Path.of(System.getProperty("webanalytics.repoRoot"), "infra/clickhouse");
    static final Network NETWORK = Network.newNetwork();
    static final String PASSWORD = "s05-test-service";
    @Container static final GenericContainer<?> CH1 = node("clickhouse-1");
    @Container static final GenericContainer<?> CH2 = node("clickhouse-2");
    @Container static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:17.12-alpine")
        .withDatabaseName("webanalytics").withUsername("webanalytics").withPassword("s05-test-pg");
    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate pg;
    static final String FROM = "2026-12-01T10:00:00Z", TO = "2026-12-01T11:00:00Z";

    static GenericContainer<?> node(String alias) {
        return new GenericContainer<>("clickhouse/clickhouse-server:25.8.33.6")
            .withNetwork(NETWORK).withNetworkAliases(alias)
            .withEnv("CLICKHOUSE_USER", "analytics_bootstrap").withEnv("CLICKHOUSE_PASSWORD", "s05-test-init")
            .withEnv("CLICKHOUSE_INIT_PASSWORD", "s05-test-init")
            .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1").withEnv("CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS", "1")
            .withEnv("CLICKHOUSE_INIT_TIMEOUT", "30").withEnv("CLICKHOUSE_CLUSTER_SECRET", "s05-test-cluster")
            .withEnv("CLICKHOUSE_WRITER_USER", "analytics_writer").withEnv("CLICKHOUSE_WRITER_PASSWORD", PASSWORD)
            .withEnv("CLICKHOUSE_READER_USER", "analytics_reader").withEnv("CLICKHOUSE_READER_PASSWORD", PASSWORD)
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS), "/opt/analytics")
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS.resolve("sharded/cluster.xml")),
                "/etc/clickhouse-server/config.d/analytics-cluster.xml")
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS.resolve("single/bootstrap.xml")),
                "/etc/clickhouse-server/users.d/zz-bootstrap.xml")
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS.resolve("bootstrap.sh")),
                "/docker-entrypoint-initdb.d/00-access.sh")
            .withExposedPorts(8123).waitingFor(Wait.forHttp("/ping").forPort(8123).forStatusCode(200))
            .withStartupTimeout(Duration.ofSeconds(120));
    }
    static String url(GenericContainer<?> node) {
        return "jdbc:clickhouse://" + node.getHost() + ":" + node.getMappedPort(8123) + "/analytics";
    }
    @DynamicPropertySource static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", PG::getJdbcUrl); r.add("spring.datasource.username", PG::getUsername);
        r.add("spring.datasource.password", PG::getPassword); r.add("webanalytics.clickhouse.url", () -> url(CH1));
        r.add("webanalytics.clickhouse.user", () -> "analytics_reader"); r.add("webanalytics.clickhouse.password", () -> PASSWORD);
    }
    @BeforeAll static void initializeTwice() throws Exception {
        for (int n=0; n<2; n++) {
            var result = CH1.execInContainer("bash", "/opt/analytics/sharded/init.sh");
            assertThat(result.getExitCode()).as(result.getStdout()+result.getStderr()).isZero();
        }
    }
    static UUID id(int n) { return UUID.fromString(String.format("00000000-0000-4000-8000-%012d",n)); }
    static Connection connect(GenericContainer<?> node, String user) throws Exception {
        Properties p = new Properties(); p.setProperty("user",user); p.setProperty("password",PASSWORD);
        p.setProperty("socket_timeout","15000"); p.setProperty("connection_timeout","2000"); p.setProperty("retry","0");
        p.setProperty("clickhouse_setting_skip_unavailable_shards","0");
        p.setProperty("clickhouse_setting_async_insert","0"); p.setProperty("clickhouse_setting_distributed_foreground_insert","1");
        return DriverManager.getConnection(url(node),p);
    }
    static long count(GenericContainer<?> node,String sql) throws Exception {
        try(var c=connect(node,"analytics_reader");var s=c.createStatement();var r=s.executeQuery(sql)) {
            assertThat(r.next()).isTrue();return r.getLong(1);
        }
    }
    static String filter(UUID site) { return " WHERE website_id='"+site+"'"; }
    static long local(GenericContainer<?> node,UUID site) throws Exception {
        return count(node,"SELECT count() FROM analytics.events_local"+filter(site));
    }
    static String key(UUID site,int event) { return site+"/"+id(event); }
    static Set<String> logicalIds(GenericContainer<?> node,String table,UUID... sites) throws Exception {
        String siteList=Arrays.stream(sites).map(site->"'"+site+"'").collect(java.util.stream.Collectors.joining(","));
        try(var c=connect(node,"analytics_reader");var s=c.createStatement();var r=s.executeQuery(
            "SELECT DISTINCT toString(website_id),toString(event_id) FROM analytics."+table+" WHERE website_id IN ("+siteList+")")) {
            Set<String> ids=new TreeSet<>();
            while(r.next())ids.add(r.getString(1)+"/"+r.getString(2));
            return ids;
        }
    }
    // Stable candidate sequence; ClickHouse computes the actual hash, never Java's UUID hashCode.
    static UUID candidate(int parity,int first) throws Exception {
        for(int n=first;n<first+100;n++) {
            UUID site=id(n);
            if(count(CH1,"SELECT cityHash64(toString(toUUID('"+site+"'))) % 2")==parity)return site;
        }
        throw new AssertionError("No routing candidate in bounded sequence");
    }
    void register(UUID site) {
        pg.update("INSERT INTO websites (website_id,name,domain,created_at) VALUES (?,?,?,?) ON CONFLICT DO NOTHING",
            site,"S05",site+".example.com",OffsetDateTime.parse("2026-12-01T00:00:00Z"));
    }
    record Event(UUID site,int event,int visitor,int session,String type,String path,String country,String time) {}
    static Event e(UUID site,int event,int visitor,int session,String type,String path,String country,String time) {
        return new Event(site,event,visitor,session,type,path,country,time);
    }
    static void insert(List<Event> events) throws Exception {
        try(var c=connect(CH1,"analytics_writer");var s=c.prepareStatement("INSERT INTO analytics.events "
            +"(website_id,event_id,visitor_id,session_id,event_type,page_path,country,device_type,event_time,received_at) VALUES (?,?,?,?,?,?,?,?,?,?)")) {
            s.setQueryTimeout(30);
            for(var e:events) {
                s.setObject(1,e.site());s.setObject(2,id(e.event()));s.setObject(3,id(e.visitor()));s.setObject(4,id(e.session()));
                s.setString(5,e.type());s.setString(6,e.path());s.setString(7,e.country());s.setString(8,"UNKNOWN");
                s.setObject(9,Instant.parse(e.time()));s.setObject(10,Instant.parse(e.time()));s.addBatch();
            }
            assertThat(s.executeBatch()).hasSize(events.size());
        }
    }
    void expect(UUID site,String endpoint,String expected) throws Exception {
        mvc.perform(get("/api/v1/analytics/"+site+"/"+endpoint).param("from",FROM).param("to",TO))
            .andExpect(status().isOk()).andExpect(content().json(expected,true));
    }
    void golden(UUID a) throws Exception {
        expect(a,"summary","{\"totalEvents\":5,\"pageViews\":3,\"uniqueVisitors\":2,\"sessions\":3,\"purchaseEvents\":1}");
        expect(a,"top-pages","{\"items\":[{\"pagePath\":\"/p\",\"views\":2},{\"pagePath\":\"/\",\"views\":1}]}");
        expect(a,"traffic","{\"items\":[{\"bucketStart\":\"2026-12-01T10:00:00Z\",\"pageViews\":3,\"uniqueVisitors\":2}]}");
        expect(a,"countries","{\"items\":[{\"country\":\"UA\",\"views\":2},{\"country\":\"PL\",\"views\":1}]}");
        mvc.perform(get("/api/v1/analytics/"+a+"/traffic").param("from",FROM).param("to",TO).param("granularity","day"))
            .andExpect(status().isOk()).andExpect(jsonPath("$.items[0].bucketStart").value("2026-12-01T00:00:00Z"))
            .andExpect(jsonPath("$.items[0].pageViews").value(3)).andExpect(jsonPath("$.items[0].uniqueVisitors").value(2));
    }
    @Test void T14_topologyRolesRoutingGlobalTotalsAndGoldenReplay() throws Exception {
        for(var node:List.of(CH1,CH2)) {
            var verified=node.execInContainer("bash","-c","cd /opt/analytics && CLICKHOUSE_PASSWORD=$CLICKHOUSE_INIT_PASSWORD clickhouse-client --user analytics_init --multiquery < sharded/verify-schema.sql");
            assertThat(verified.getExitCode()).as(verified.getStdout()+verified.getStderr()).isZero();
            var smoke=node.execInContainer("bash","/opt/analytics/smoke.sh");
            assertThat(smoke.getExitCode()).as(smoke.getStdout()+smoke.getStderr()).isZero();
            try(var c=connect(node,"analytics_writer");var s=c.createStatement();var r=s.executeQuery(
                "SELECT toUInt8(getSetting('async_insert')),toUInt8(getSetting('distributed_foreground_insert')),toUInt8(getSetting('skip_unavailable_shards'))")) {
                r.next();assertThat(List.of(r.getInt(1),r.getInt(2),r.getInt(3))).containsExactly(0,1,0);
            }
        }
        UUID a=candidate(0,5100),b=candidate(1,5200);register(a);register(b);
        var events=List.of(e(a,5,1,3,"CLICK","/p","UA","2026-12-01T10:40:00Z"),
            e(a,6,2,2,"PAGE_VIEW","/","PL",TO),e(a,3,2,2,"PAGE_VIEW","/p","PL","2026-12-01T10:10:00Z"),
            e(a,2,1,1,"PAGE_VIEW","/p","UA","2026-12-01T10:05:00Z"),e(b,7,1,1,"PAGE_VIEW","/","ZZ","2026-12-01T10:30:00Z"),
            e(a,4,1,1,"PURCHASE","/p","UA","2026-12-01T10:15:00Z"),e(a,1,1,1,"PAGE_VIEW","/","UA",FROM),
            e(a,2,1,1,"PAGE_VIEW","/p","UA","2026-12-01T10:05:00Z"));
        insert(events);golden(a);
        assertThat(local(CH1,a)).isEqualTo(7);assertThat(local(CH2,a)).isZero();
        assertThat(local(CH1,b)).isZero();assertThat(local(CH2,b)).isEqualTo(1);
        String sites=" WHERE website_id IN ('"+a+"','"+b+"')";
        assertThat(count(CH1,"SELECT count() FROM analytics.events"+sites)).isEqualTo(8);
        assertThat(count(CH1,"SELECT uniqExact(tuple(website_id,event_id)) FROM analytics.events"+sites)).isEqualTo(7);
        insert(events);golden(a);
        assertThat(local(CH1,a)).isEqualTo(14);assertThat(local(CH2,a)).isZero();
        assertThat(local(CH1,b)).isZero();assertThat(local(CH2,b)).isEqualTo(2);
        assertThat(count(CH1,"SELECT uniqExact(tuple(website_id,event_id)) FROM analytics.events"+sites)).isEqualTo(7);
        expect(b,"summary","{\"totalEvents\":1,\"pageViews\":1,\"uniqueVisitors\":1,\"sessions\":1,\"purchaseEvents\":0}");
        System.out.printf("[S05 T14] A=%s hash%%2=0 local=14/0; B=%s hash%%2=1 local=0/2; global raw=16 logical=7; golden A window logical=5%n",a,b);
    }
    @Test void T15_targetShardFailureRejectsWriteAndAllEndpointsThenWholeBatchRetry() throws Exception {
        UUID good=candidate(0,5300),bad=candidate(1,5400);register(good);register(bad);
        var batch=List.of(e(good,51,1,1,"PAGE_VIEW","/","UA",FROM),e(bad,52,2,2,"PAGE_VIEW","/","PL",FROM));
        // A separate, out-of-window probe proves routing without pre-storing the failed IDs.
        insert(List.of(e(bad,50,2,2,"PAGE_VIEW","/probe","PL","2026-12-01T09:59:59Z")));
        assertThat(local(CH1,bad)).isZero();assertThat(local(CH2,bad)).isEqualTo(1);
        assertThat(logicalIds(CH1,"events",good,bad)).containsExactly(key(bad,50));
        CH2.getDockerClient().pauseContainerCmd(CH2.getContainerId()).exec();
        try {
            long start=System.nanoTime();
            assertThatThrownBy(()->insert(batch)).isInstanceOf(SQLException.class);
            assertThat(Duration.ofNanos(System.nanoTime()-start)).isLessThan(Duration.ofSeconds(40));
            for(String endpoint:List.of("summary","top-pages","traffic","countries")) {
                mvc.perform(get("/api/v1/analytics/"+bad+"/"+endpoint).param("from",FROM).param("to",TO))
                    .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"));
            }
        } finally { CH2.getDockerClient().unpauseContainerCmd(CH2.getContainerId()).exec(); }
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(45)).untilAsserted(()->{
            assertThat(local(CH2,bad)).isGreaterThanOrEqualTo(1);
        });
        insert(batch); // Explicit whole-batch replay; no Kafka/offset guarantee is claimed here.
        for(UUID site:List.of(good,bad))expect(site,"summary","{\"totalEvents\":1,\"pageViews\":1,\"uniqueVisitors\":1,\"sessions\":1,\"purchaseEvents\":0}");
        assertThat(local(CH2,good)).isZero();assertThat(local(CH1,bad)).isZero();
        assertThat(local(CH1,good)).isGreaterThanOrEqualTo(1);assertThat(local(CH2,bad)).isGreaterThanOrEqualTo(2);
        assertThat(logicalIds(CH1,"events_local",good,bad)).containsExactly(key(good,51));
        assertThat(logicalIds(CH2,"events_local",good,bad)).containsExactlyInAnyOrder(key(bad,50),key(bad,52));
        assertThat(logicalIds(CH1,"events",good,bad)).containsExactlyInAnyOrder(key(bad,50),key(good,51),key(bad,52));
        System.out.printf("[S05 T15 storage] target=%s probe=50; new failed IDs=51/52 absent before outage; exact local/global IDs recovered; raw good=%d bad=%d window logical=1+1%n",bad,local(CH1,good),local(CH2,bad));
    }
    @Test void T15_realProcessorKeepsOffsetsAndAutomaticallyRetriesAfterShardRecovery() throws Exception {
        ProcessorShardFailureScenario.run(this);
    }
}
