package com.example.webanalytics.loadtest;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OracleTest {

    @TempDir
    Path run;

    EventGenerator generator;

    @BeforeEach
    void setUp() throws Exception {
        DatasetSpec spec = EventGeneratorTest.spec("oracle", DatasetSpec.Distribution.UNIFORM);
        Sites sites = Sites.offline(spec);
        spec.write(run);
        sites.write(run);
        generator = new EventGenerator(spec, sites);
        // Indexes 0..9: 0-6 accepted, 7 rejected (400), 8 unknown (503), 9 unknown (no response).
        try (OutcomeRecorder recorder = new OutcomeRecorder(run)) {
            for (int i = 0; i < 7; i++) {
                recorder.record(i, 202, i, 5, 300);
            }
            recorder.record(7, 400, 7, 5, 300);
            recorder.record(8, 503, 8, 6000, 300);
            recorder.record(9, 0, 9, 15000, 300);
        }
    }

    private Path stored(String... lines) throws Exception {
        Path file = run.resolve("stored.tsv");
        Files.write(file, List.of(lines));
        return file;
    }

    private String row(long index, int rows) {
        return generator.websiteId(index) + "\t" + generator.eventId(index) + "\t" + rows;
    }

    @Test
    void exactRun_passes() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            rows.add(row(i, 1));
        }
        Oracle.Report report = Oracle.evaluate(run, stored(rows.toArray(String[]::new)));
        assertThat(report.pass()).isTrue();
        assertThat(report.exactMatch()).isTrue();
        assertThat(report.submitted()).isEqualTo(10);
        assertThat(report.accepted()).isEqualTo(7);
        assertThat(report.rejected()).isEqualTo(1);
        assertThat(report.unknown()).isEqualTo(2);
        assertThat(report.storedLogical()).isEqualTo(7);
        assertThat(report.unknownNotStored()).isEqualTo(2);
    }

    @Test
    void duplicatesAndStoredUnknownOutcomes_areNotFailures() throws Exception {
        Oracle.Report report = Oracle.evaluate(run, stored(
                row(0, 3), row(1, 1), row(2, 2), row(3, 1), row(4, 1), row(5, 1), row(6, 1), row(8, 1)));
        assertThat(report.pass()).isTrue();
        assertThat(report.rawRows()).isEqualTo(11);
        assertThat(report.physicalDuplicates()).isEqualTo(3);
        assertThat(report.storedLogical()).isEqualTo(8);
        assertThat(report.unknownStored()).isEqualTo(1);
        assertThat(report.exactMatch()).isFalse();
    }

    @Test
    void missingAcceptedEvent_fails() throws Exception {
        Oracle.Report report = Oracle.evaluate(run, stored(row(0, 1), row(1, 1), row(2, 1), row(3, 1), row(4, 1),
                row(6, 1)));
        assertThat(report.pass()).isFalse();
        assertThat(report.missing()).isEqualTo(1);
        assertThat(report.missingSamples()).singleElement().asString()
                .contains(generator.eventId(5).toString()).contains("index 5");
    }

    @Test
    void unexpectedRows_fail_foreignId_neverSubmitted_wrongWebsite_rejectedStored() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            rows.add(row(i, 1));
        }
        rows.add(generator.websiteId(0) + "\t" + UUID.randomUUID() + "\t1");             // other run / client
        rows.add(row(42, 1));                                                              // never submitted
        rows.add(UUID.randomUUID() + "\t" + generator.eventId(1) + "\t1");               // wrong website
        rows.add(row(7, 1));                                                               // rejected but stored
        Oracle.Report report = Oracle.evaluate(run, stored(rows.toArray(String[]::new)));
        assertThat(report.pass()).isFalse();
        assertThat(report.unexpected()).isEqualTo(3);
        assertThat(report.rejectedStored()).isEqualTo(1);
        assertThat(report.missing()).isZero();
        assertThat(report.unexpectedSamples()).hasSize(3);
        assertThat(report.toJson()).contains("\"verdict\": \"FAIL\"").contains("\"unexpected\": 3");
    }

    @Test
    void recorderWritesCompressedManifest_andRefusesASecondSimulationInTheSameRun() throws Exception {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(new GZIPInputStream(
                Files.newInputStream(run.resolve(OutcomeRecorder.FILE))), StandardCharsets.US_ASCII))) {
            List<String> lines = in.lines().toList();
            assertThat(lines).hasSize(11).startsWith("index,outcome,status,startMs,latencyMs,bytes");
            assertThat(lines).contains("7,R,400,7,5,300", "8,U,503,8,6000,300", "9,U,0,9,15000,300");
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new OutcomeRecorder(run))
                .hasMessageContaining("use a new runId");
    }

    @Test
    void generatedButUnrecordedEvents_areUnknownNotUnexpected() throws Exception {
        // Indexes 10-11 were generated (in flight) when the generator stopped: no outcome recorded.
        Files.writeString(run.resolve("manifest.properties"), "generated=12\n");
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            rows.add(row(i, 1));
        }
        rows.add(row(11, 1));
        Oracle.Report report = Oracle.evaluate(run, stored(rows.toArray(String[]::new)));
        assertThat(report.pass()).isTrue();
        assertThat(report.unexpected()).isZero();
        assertThat(report.unrecorded()).isEqualTo(2);
        assertThat(report.unrecordedStored()).isEqualTo(1);
        assertThat(report.exactMatch()).isFalse();

        // Beyond the generated range it is still unexpected.
        Oracle.Report beyond = Oracle.evaluate(run, stored(row(0, 1), row(12, 1)));
        assertThat(beyond.unexpected()).isEqualTo(1);
        assertThat(beyond.pass()).isFalse();
    }
}
