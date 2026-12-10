package com.example.webanalytics.analytics;

import static com.example.webanalytics.analytics.ClickHouseShardingIT.*;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.*;
import com.example.webanalytics.processor.EventProcessorApplication;
import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import com.example.webanalytics.processor.storage.ClickHouseEventWriter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.Path;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ContainerProperties;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/** Test-only orchestration of the production Processor; no replacement listener/writer/retry code. */
final class ProcessorShardFailureScenario {
    private static final String TOPIC="web-events.v1";
    private static final Duration DEADLINE=Duration.ofSeconds(90);

    static void run(ClickHouseShardingIT api) throws Exception {
        UUID good=candidate(0,5500),bad=candidate(1,5600);
        api.register(good);api.register(bad);
        String group="s05-t15-"+UUID.randomUUID();
        Path root=Path.of(System.getProperty("webanalytics.repoRoot"));
        try(var kafka=new KafkaContainer("apache/kafka:3.9.2")
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE","false")
                .withCopyFileToContainer(MountableFile.forHostPath(root.resolve("infra/kafka/create-topic.sh")),"/opt/webanalytics/create-topic.sh")) {
            kafka.start();
            var initialized=kafka.execInContainer("env","KAFKA_BOOTSTRAP_SERVERS=localhost:9093","bash","/opt/webanalytics/create-topic.sh");
            assertThat(initialized.getExitCode()).as(initialized.getStdout()+initialized.getStderr()).isZero();
            try(var admin=Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,kafka.getBootstrapServers(),
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,5000,AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,3000));
                var processor=new SpringApplicationBuilder(EventProcessorApplication.class).web(WebApplicationType.NONE).run(
                    // Load the Processor's actual YAML, not Analytics' same-named classpath resource.
                    "--spring.config.location="+root.resolve("event-processor/src/main/resources/application.yaml").toUri(),
                    "--spring.main.web-application-type=none",
                    "--spring.kafka.bootstrap-servers="+kafka.getBootstrapServers(),
                    "--spring.datasource.url="+url(CH1),"--spring.datasource.username=analytics_writer",
                    "--spring.datasource.password="+PASSWORD,
                    "--webanalytics.kafka.group-id="+group,"--webanalytics.kafka.topic="+TOPIC,
                    "--webanalytics.processor.auto-startup=false",
                    // Flyway is present only because this test shares Analytics' classpath.
                    "--spring.flyway.enabled=false")) {
                assertThat(processor.getBean(ClickHouseEventWriter.class)).isNotNull();
                var listener=processor.getBean(KafkaListenerEndpointRegistry.class)
                    .getListenerContainer(KafkaListenerConfiguration.LISTENER_ID);
                assertThat(listener).isNotNull();
                assertThat(listener.getContainerProperties().getAckMode()).isEqualTo(ContainerProperties.AckMode.BATCH);
                assertThat(listener.getContainerProperties().isSyncCommits()).isTrue();
                var metrics=processor.getBean(MeterRegistry.class);
                // Verify the ACTUAL Processor datasource, not a stand-in JDBC connection.
                try(var c=processor.getBean(DataSource.class).getConnection();var s=c.createStatement();var r=s.executeQuery(
                    "SELECT currentUser(),toUInt8(getSetting('async_insert')),toUInt8(getSetting('distributed_foreground_insert')),toUInt8(getSetting('skip_unavailable_shards'))")) {
                    r.next();assertThat(r.getString(1)).isEqualTo("analytics_writer");
                    assertThat(List.of(r.getInt(2),r.getInt(3),r.getInt(4))).containsExactly(0,1,0);
                }
                var probes=List.of(event(good,601,"2026-12-01T09:59:59Z","/probe","UA"),
                    event(bad,602,"2026-12-01T09:59:59Z","/probe","PL"));
                assertThat(publish(kafka,probes)).isEqualTo(2);
                listener.start();
                await().alias("baseline Processor commit/drain on all six partitions").atMost(DEADLINE)
                    .untilAsserted(()->assertThat(committed(admin,group)).isEqualTo(ends(admin)));
                assertThat(logicalIds(CH1,"events_local",good,bad)).containsExactly(key(good,601));
                assertThat(logicalIds(CH2,"events_local",good,bad)).containsExactly(key(bad,602));
                // Freeze only the listener to preload one mixed-shard poll batch, not the writer/error handler.
                listener.stop();
                assertThat(listener.isRunning()).isFalse();
                var before=committed(admin,group);
                assertThat(before.get(new TopicPartition(TOPIC,0))).isEqualTo(2L);
                var batch=new ArrayList<IngestedEvent>();
                Set<String> goodExpected=new TreeSet<>(),badExpected=new TreeSet<>();
                goodExpected.add(key(good,601));badExpected.add(key(bad,602));
                for(int n=0;n<5;n++) {
                    batch.add(event(good,610+2*n,FROM,"/recovery","UA"));goodExpected.add(key(good,610+2*n));
                    batch.add(event(bad,611+2*n,FROM,"/recovery","PL"));badExpected.add(key(bad,611+2*n));
                }
                batch.add(batch.get(0));batch.add(batch.get(1)); // immutable duplicates, still 12 Kafka ACKs
                Set<String> allExpected=new TreeSet<>(goodExpected);allExpected.addAll(badExpected);
                assertThat(logicalIds(CH1,"events",good,bad)).containsExactlyInAnyOrder(key(good,601),key(bad,602));
                double errorsBefore=metrics.get("processor.write.errors").counter().count();
                double writtenBefore=metrics.get("processor.events.written").counter().count();
                boolean paused=false;
                try {
                    CH2.getDockerClient().pauseContainerCmd(CH2.getContainerId()).exec();paused=true;
                    int acknowledged=publish(kafka,batch);
                    assertThat(acknowledged).isEqualTo(12);
                    var expectedEnd=ends(admin);
                    assertThat(expectedEnd.get(new TopicPartition(TOPIC,0))).isEqualTo(14L);
                    listener.start();
                    await().alias("two real failed INSERT attempts with unchanged committed offsets").atMost(DEADLINE)
                        .untilAsserted(()->{
                            assertThat(committed(admin,group)).as("failed batch must not be committed").isEqualTo(before);
                            assertThat(metrics.get("processor.write.errors").counter().count()-errorsBefore).isGreaterThanOrEqualTo(2);
                        });
                    assertThat(metrics.get("processor.events.written").counter().count()).isEqualTo(writtenBefore);
                    for(String endpoint:List.of("summary","top-pages","traffic","countries")) {
                        api.mvc.perform(get("/api/v1/analytics/"+bad+"/"+endpoint).param("from",FROM).param("to",TO))
                            .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"));
                        assertThat(committed(admin,group)).as("no commit during unavailable-shard API checks").isEqualTo(before);
                    }
                    double failures=metrics.get("processor.write.errors").counter().count()-errorsBefore;
                    System.out.printf("[S05 T15 Processor outage] target=%s local probe=0/1; settings=0/1/0; ACKs=%d; offsets before=%s outage=%s end=%s; failed INSERT attempts=%.0f%n",
                        bad,acknowledged,before,committed(admin,group),expectedEnd,failures);
                    CH2.getDockerClient().unpauseContainerCmd(CH2.getContainerId()).exec();paused=false;
                    // No insert(), produce(), seek(), listener restart or manual retry after recovery.
                    await().alias("production error handler automatically retries and commits to ALL log ends").atMost(DEADLINE)
                        .untilAsserted(()->assertThat(committed(admin,group)).isEqualTo(expectedEnd));
                    // Synchronous ACK/commit must already imply local visibility: no storage polling here.
                    assertThat(logicalIds(CH1,"events_local",good,bad)).isEqualTo(goodExpected);
                    assertThat(logicalIds(CH2,"events_local",good,bad)).isEqualTo(badExpected);
                    assertThat(logicalIds(CH1,"events",good,bad)).isEqualTo(allExpected);
                    assertThat(ends(admin)).as("no publication after recovery").isEqualTo(expectedEnd);
                    assertThat(metrics.get("processor.events.written").counter().count()-writtenBefore).isEqualTo(12);
                    assertThat(metrics.get("processor.poison.records").counter().count()).isZero();
                    for(UUID site:List.of(good,bad)) {
                        api.expect(site,"summary","{\"totalEvents\":5,\"pageViews\":5,\"uniqueVisitors\":1,\"sessions\":1,\"purchaseEvents\":0}");
                        api.expect(site,"top-pages","{\"items\":[{\"pagePath\":\"/recovery\",\"views\":5}]}");
                        api.expect(site,"traffic","{\"items\":[{\"bucketStart\":\"2026-12-01T10:00:00Z\",\"pageViews\":5,\"uniqueVisitors\":1}]}");
                        api.expect(site,"countries","{\"items\":[{\"country\":\""+(site.equals(good)?"UA":"PL")+"\",\"views\":5}]}");
                    }
                    long raw1=local(CH1,good),raw2=local(CH2,bad);
                    assertThat(raw1).isGreaterThanOrEqualTo(7);assertThat(raw2).isGreaterThanOrEqualTo(7);
                    assertThat(local(CH1,bad)).isZero();assertThat(local(CH2,good)).isZero();
                    System.out.printf("[S05 T15 Processor recovery] offsets=%s end=%s lag=0 all 6 partitions; exact local IDs=6/6 including probes, window logical=5+5; missing=0 unexpected=0; raw=%d/%d physical duplicates=%d; automatic retry, no manual replay%n",
                        committed(admin,group),expectedEnd,raw1,raw2,raw1+raw2-allExpected.size());
                } finally {
                    // Recover own shard before Spring shutdown waits for its in-flight write.
                    if(paused)CH2.getDockerClient().unpauseContainerCmd(CH2.getContainerId()).exec();
                }
            }
        }
    }
    private static IngestedEvent event(UUID site,int event,String time,String path,String country) {
        WebEvent payload=WebEvent.newBuilder().setWebsiteId(site.toString()).setEventId(id(event).toString())
            .setVisitorId(id(6001).toString()).setSessionId(id(6002).toString()).setEventType(EventType.PAGE_VIEW)
            .setPagePath(path).setCountry(country).setDeviceType(DeviceType.UNKNOWN)
            .setTimestampMs(Instant.parse(time).toEpochMilli()).build();
        return KafkaEventRecords.ingest(payload,Clock.fixed(Instant.parse("2026-12-07T12:00:05Z"),ZoneOffset.UTC));
    }
    private static int publish(KafkaContainer kafka,List<IngestedEvent> events) throws Exception {
        Map<String,Object> p=new HashMap<>();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,kafka.getBootstrapServers());p.put(ProducerConfig.ACKS_CONFIG,"all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,true);p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,10000);
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,5000);p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,5000);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,StringSerializer.class);p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,ByteArraySerializer.class);
        try(var producer=new KafkaProducer<String,byte[]>(p)) {
            var futures=new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
            // One partition deliberately keeps the entire preloaded mixed-shard batch behind one commit boundary.
            for(var e:events)futures.add(producer.send(new ProducerRecord<>(TOPIC,0,KafkaEventRecords.key(e.getEvent()),KafkaEventRecords.value(e))));
            for(var f:futures)assertThat(f.get(15,TimeUnit.SECONDS).partition()).isZero();
            return futures.size();
        }
    }
    private static Map<TopicPartition,Long> committed(Admin admin,String group) throws Exception {
        var actual=admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5,TimeUnit.SECONDS);
        var result=new TreeMap<TopicPartition,Long>(Comparator.comparingInt(TopicPartition::partition));
        for(int p=0;p<6;p++){var tp=new TopicPartition(TOPIC,p);result.put(tp,actual.containsKey(tp)?actual.get(tp).offset():0L);}
        return result;
    }
    private static Map<TopicPartition,Long> ends(Admin admin) throws Exception {
        Map<TopicPartition,OffsetSpec> request=new HashMap<>();
        for(int p=0;p<6;p++)request.put(new TopicPartition(TOPIC,p),OffsetSpec.latest());
        var actual=admin.listOffsets(request).all().get(5,TimeUnit.SECONDS);
        var result=new TreeMap<TopicPartition,Long>(Comparator.comparingInt(TopicPartition::partition));
        actual.forEach((tp,info)->result.put(tp,info.offset()));return result;
    }
}
