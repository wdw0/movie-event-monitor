package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Json;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.producer.SyntheticMovieGenerator;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.function.DoubleFunction;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Testa a topologia real com o TopologyTestDriver: o stream-time avança apenas com os timestamps
 * enviados, então fechamento de janelas, grace, Suppress, repartição e Joins são exercitados sem relógio real.
 */
class MovieStreamsTopologyTest {
    private static final Instant BASE = Instant.parse("2026-01-05T00:00:00Z");
    private static final String IN = "sim.movie-events", OUT = "sim.movie-derived-events";
    private static final int FILLER = 999;

    // ---------- S01 ----------

    @Test void s01FirstObservationOnlyInitializesState() {
        try (var rig = new Rig()) {
            rig.send(obs(1, 0, 20, 7.7, 100));
            assertTrue(rig.events().isEmpty());
        }
    }

    @Test void s01EmitsAtExactDecimalLimitsWithEvidenceAndEventTime() {
        try (var rig = new Rig()) {
            rig.send(obs(1, 0, 20, 7.7, 100));
            rig.send(obs(1, 0.5, 25, 8.2, 200));
            var records = rig.records(CepEvents.TRENDING);
            assertEquals(1, records.size());
            var record = records.get(0);
            assertEquals("1", record.key());
            assertEquals(at(0.5), record.getRecordTime(), "timestamp Kafka = observação atual");
            MovieAlertEvent event = record.value();
            assertEquals(List.of("popularity", "voteCount", "rating"), event.details().get("matchedIndicators"));
            assertEquals("MOVIE_TRENDING:SIMULATION:1:" + at(0.5).toEpochMilli(), event.eventId());
            assertEquals(7.7, event.details().get("previousRating"));
            assertEquals(8.2, event.details().get("currentRating"));
        }
    }

    @Test void s01OneCriterionDoesNotEmitAndConsecutiveConfirmationsEmitTwice() {
        try (var rig = new Rig()) {
            rig.send(obs(1, 0, 20, 7.0, 100));
            rig.send(obs(1, 0.5, 20, 7.5, 100));
            assertEquals(0, rig.events(CepEvents.TRENDING).size(), "apenas a avaliação subiu");
            rig.send(obs(1, 1, 25, 7.5, 200));
            rig.send(obs(1, 1.5, 30, 7.5, 300));
            assertEquals(2, rig.events(CepEvents.TRENDING).size(), "uma emissão por par consecutivo positivo");
        }
    }

    @Test void s01RejectsDuplicateAndOlderObservationsWithoutReemitting() {
        try (var rig = new Rig()) {
            rig.send(obs(1, 0, 20, 7, 100));
            rig.send(obs(1, 1, 25, 7, 200));
            assertEquals(1, rig.events(CepEvents.TRENDING).size());
            rig.send(obs(1, 1, 25, 7, 200));          // duplicata
            rig.send(obs(1, 0.5, 100, 9, 999));       // antiga
            assertEquals(1, rig.events(CepEvents.TRENDING).size(), "rejeição não reemite o resultado anterior");
            rig.send(obs(1, 2, 26, 7, 210));          // comparada com h=1, não com a antiga
            assertEquals(1, rig.events(CepEvents.TRENDING).size());
            rig.send(obs(1, 3, 31, 7, 310));
            var events = rig.events(CepEvents.TRENDING);
            assertEquals(2, events.size());
            assertEquals(at(2).toString(), events.get(1).details().get("previousObservedAt"));
        }
    }

    @Test void s01ComparesWithTheActualPreviousObservation() {
        try (var rig = new Rig()) {
            rig.send(obs(1, 0, 20, 7, 100));
            rig.send(obs(1, 1, 10, 7, 100));          // queda: regra falsa, mas atualiza a anterior
            rig.send(obs(1, 2, 15.5, 7.6, 100));      // +5,5 e +0,6 em relação a h=1
            var events = rig.events(CepEvents.TRENDING);
            assertEquals(1, events.size());
            assertEquals(10.0, events.get(0).details().get("previousPopularity"));
        }
    }

    @Test void invalidRecordsAreDiscardedWithoutStoppingTheTopology() {
        try (var rig = new Rig()) {
            rig.input.pipeInput("1", "{not json", at(0));
            rig.input.pipeInput("1", "{\"eventType\":\"MOVIE_UPDATE\",\"movieId\":1,\"title\":\"Old\",\"rating\":9,"
                    + "\"voteCount\":999,\"popularity\":99,\"timestamp\":\"2026-01-05T00:00:00Z\"}", at(0));   // contrato v1
            rig.send(MovieEvent.observation("TMDB", 1, "Real", null, 9, 999, 99, at(0.1), List.of()));       // outro ambiente
            rig.input.pipeInput("2", Json.write(obs(1, 0.2, 99, 9, 999)), at(0.2));                            // chave divergente
            rig.send(obs(1, 0.3, -5, 7, 100));                                                                 // popularidade inválida
            rig.send(obs(1, 1, 20, 7.7, 100));
            rig.send(obs(1, 1.5, 25, 8.2, 200));
            var events = rig.events(CepEvents.TRENDING);
            assertEquals(1, events.size(), "a topologia continua e os inválidos não viram 'anterior'");
            assertEquals(20.0, events.get(0).details().get("previousPopularity"));
        }
    }

    // ---------- S02 (Hopping 24h, avanço 6h, grace 1h) ----------

    @Test void s02EmitsOnlyFinalResultsAfterEachWindowCloses() {
        try (var rig = new Rig()) {
            for (int k = 0; k <= 24; k++) rig.send(obs(2, k * 0.5, 40 + k, 7, 100));   // h0..h12, P 40→64
            assertEquals(0, rig.events(CepEvents.POPULARITY_SURGE).size(), "nenhum resultado preliminar");

            rig.advanceTo(13);                                                           // fecha [-12h, 12h)
            var records = rig.records(CepEvents.POPULARITY_SURGE);
            assertEquals(1, records.size());
            Map<String, Object> d = records.get(0).value().details();
            assertEquals(at(-12).toString(), d.get("windowStart"));
            assertEquals(at(12).toString(), d.get("windowEnd"));
            assertEquals(at(0).toString(), d.get("firstObservedAt"), "intervalo observado ≠ fronteira da janela");
            assertEquals(at(11.5).toString(), d.get("lastObservedAt"));
            assertEquals(24, d.get("observationCount"));
            assertEquals(at(11.5), records.get(0).getRecordTime(), "timestamp após Aggregate+Suppress = fim observado");

            rig.advanceTo(25);                                                           // fecha [-6h,18h) e [0h,24h)
            assertEquals(3, rig.events(CepEvents.POPULARITY_SURGE).size(), "uma emissão por janela final positiva");
        }
    }

    @Test void s02CountsRepeatedInstantsOnlyOnce() {
        try (var rig = new Rig()) {
            List<MovieEvent> events = new ArrayList<>();
            for (double h : new double[]{0, .5, 1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, 6}) {
                events.add(obs(3, h, 40 + 8 * h, 7, 100));
                events.add(obs(3, h, 40 + 8 * h, 7, 100));                               // repetição
                events.add(obs(4, h, 40 + 8 * h, 7, 100));
            }
            events.add(obs(4, 5, 80, 7, 100));                                           // 12ª observação distinta
            rig.sendChronologically(events);
            rig.advanceTo(31);
            assertEquals(0, rig.events(CepEvents.POPULARITY_SURGE, 3).size(), "11 instantes distintos não bastam");
            assertEquals(3, rig.events(CepEvents.POPULARITY_SURGE, 4).size());
        }
    }

    @Test void s02LateObservationCountsWithinGraceAndIsDroppedAfterIt() {
        assertEquals(1, lateObservationScenario(24.5), "janela [0h,24h) ainda aberta (fecha em 25h)");
        assertEquals(0, lateObservationScenario(25.5), "janela já fechada: atraso além do grace");
    }

    private int lateObservationScenario(double arrivalStreamTime) {
        try (var rig = new Rig()) {
            for (double h = 1; h <= 11.5; h += .5) rig.send(obs(5, h, round2(50 + (h - 1) * 20 / 10.5), 7, 100));
            rig.advanceTo(arrivalStreamTime);
            rig.send(obs(5, 0, 40, 7, 100));                                             // chega atrasada
            rig.advanceTo(30);
            var events = rig.events(CepEvents.POPULARITY_SURGE, 5);
            events.forEach(e -> assertEquals(at(0).toString(), e.details().get("firstObservedAt")));
            return events.size();
        }
    }

    // ---------- Cenários completos do simulador (S01, S02, S03, S05 e controle) ----------

    @Test void simulatorScenariosProduceTheExpectedCompositeEvents() {
        try (var rig = new Rig()) {
            rig.sendChronologically(new SyntheticMovieGenerator().all());
            var records = rig.records(null);
            Map<String, Long> counts = records.stream().collect(Collectors.groupingBy(
                    r -> r.value().movieId() + " " + r.value().eventType(), TreeMap::new, Collectors.counting()));
            assertEquals(Map.of(
                    "900001 MOVIE_TRENDING", 1L,
                    "900002 POPULARITY_SURGE", 4L,
                    "900003 POPULARITY_SURGE", 4L,
                    "900003 MOVIE_RECEPTION_DIVERGENCE", 11L,
                    "900004 POPULARITY_SURGE", 3L,
                    "900004 MOVIE_RESURGENCE", 1L), counts, "o filme neutro 900005 não gera eventos");
            assertEquals(records.size(), records.stream().map(r -> r.value().eventId()).distinct().count(), "eventIds únicos");

            for (var record : records) {
                MovieAlertEvent e = record.value();
                assertEquals(e.timestamp(), record.getRecordTime(), "timestamp Kafka = tempo de negócio");
                if (CepEvents.RECEPTION_DIVERGENCE.equals(e.eventType())) {
                    Map<?, ?> a = (Map<?, ?>) e.details().get("popularitySurge"), b = (Map<?, ?>) e.details().get("ratingDecline");
                    Instant aStart = time(a, "firstObservedAt"), aEnd = time(a, "lastObservedAt");
                    Instant bStart = time(b, "firstObservedAt"), bEnd = time(b, "lastObservedAt");
                    assertTrue(aStart.isBefore(bStart) && bStart.isBefore(aEnd) && aEnd.isBefore(bEnd), "Allen Overlaps estrito");
                    assertEquals(aEnd.isAfter(bEnd) ? aEnd : bEnd, record.getRecordTime(), "Join: maior dos fins");
                }
                if (CepEvents.RESURGENCE.equals(e.eventType())) {
                    Map<?, ?> a = (Map<?, ?>) e.details().get("popularityDecline"), b = (Map<?, ?>) e.details().get("popularityGrowth");
                    assertTrue(time(a, "lastObservedAt").isBefore(time(b, "firstObservedAt")), "Allen Before");
                    assertEquals(75.0, ((Number) e.details().get("recoveryPercentage")).doubleValue());
                    assertEquals(at(24).toString(), a.get("windowStart"));
                    assertEquals(at(96).toString(), b.get("windowStart"));
                    assertEquals(at(119.5), record.getRecordTime());
                }
            }
        }
    }

    @Test void joinsOnlyCorrelateBehavioursOfTheSameMovie() {
        try (var rig = new Rig()) {
            List<MovieEvent> events = new ArrayList<>();
            events.addAll(series(10, h -> new double[]{linear(h, 24, 47.5, 40, 85), 7.5, 1000}));                  // só A da S05
            events.addAll(series(11, h -> new double[]{30, linear(h, 36, 59.5, 8.1, 7.0), linear(h, 36, 59.5, 1000, 1250)})); // só B da S05
            events.addAll(series(12, h -> new double[]{linear(h, 24, 47.5, 100, 40), 7.5, 1000}));                 // só queda (S03)
            events.addAll(series(13, h -> new double[]{h < 96 ? 41 : linear(h, 96, 119.5, 41, 85), 7.5, 1000}));   // só crescimento
            rig.sendChronologically(events);
            assertEquals(4, rig.events(CepEvents.POPULARITY_SURGE, 10).size(), "o lado A existe");
            assertEquals(0, rig.events(CepEvents.RECEPTION_DIVERGENCE).size());
            assertEquals(0, rig.events(CepEvents.RESURGENCE).size());
        }
    }

    @Test void s03RejectsInsufficientRecoveryAndGrowthBeforeDecline() {
        try (var rig = new Rig()) {
            List<MovieEvent> events = new ArrayList<>();
            events.addAll(series(20, h -> new double[]{h < 96 ? linear(h, 24, 47.5, 100, 40) : linear(h, 96, 119.5, 41, 62), 7.5, 1000}));
            events.addAll(series(21, h -> new double[]{h < 96 ? linear(h, 24, 47.5, 41, 85) : linear(h, 96, 119.5, 100, 40), 7.5, 1000}));
            rig.sendChronologically(events);
            assertEquals(0, rig.events(CepEvents.RESURGENCE).size(), "recuperação de 36,7% e ordem invertida");
        }
    }

    // ---------- infraestrutura de teste ----------

    private static Instant at(double hours) { return BASE.plus(Duration.ofMinutes(Math.round(hours * 60))); }

    private static Instant time(Map<?, ?> map, String key) { return Instant.parse((String) map.get(key)); }

    private static MovieEvent obs(int id, double hours, double popularity, double rating, int votes) {
        return MovieEvent.observation("SIMULATION", id, "Film " + id, "2025-01-01", rating, votes, popularity, at(hours), List.of());
    }

    /** Observações a cada 30 minutos de h=0 a h=122 (mesmo horizonte do simulador). */
    private static List<MovieEvent> series(int id, DoubleFunction<double[]> valuesAt) {
        List<MovieEvent> events = new ArrayList<>();
        for (int step = 0; step < SyntheticMovieGenerator.STEPS; step++) {
            double h = step / 2.0, v[] = valuesAt.apply(h);
            events.add(obs(id, h, round2(v[0]), round2(v[1]), (int) Math.round(v[2])));
        }
        return events;
    }

    private static double linear(double h, double h0, double h1, double v0, double v1) {
        return h <= h0 ? v0 : h >= h1 ? v1 : v0 + (v1 - v0) * (h - h0) / (h1 - h0);
    }

    private static double round2(double value) { return BigDecimal.valueOf(value).setScale(2, RoundingMode.HALF_UP).doubleValue(); }

    private static final class Rig implements AutoCloseable {
        private final TopologyTestDriver driver;
        private final TestInputTopic<String, String> input;
        private final TestOutputTopic<String, MovieAlertEvent> output;
        private final List<TestRecord<String, MovieAlertEvent>> received = new ArrayList<>();

        private Rig() {
            try {
                Properties properties = MovieStreamsApp.properties();
                properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "movie-streams-test");
                properties.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("streams-test").toString());
                driver = new TopologyTestDriver(MovieStreamsTopology.build(IN, OUT, "SIMULATION"), properties);
            } catch (java.io.IOException e) { throw new IllegalStateException(e); }
            input = driver.createInputTopic(IN, new StringSerializer(), new StringSerializer());
            output = driver.createOutputTopic(OUT, new StringDeserializer(),
                    new JsonSerde<>(MovieAlertEvent.class).serde().deserializer());
        }

        void send(MovieEvent event) { input.pipeInput(Integer.toString(event.movieId()), Json.write(event), event.timestamp()); }

        void sendChronologically(List<MovieEvent> events) {
            events.stream().sorted(Comparator.comparing(MovieEvent::timestamp)).forEach(this::send);
        }

        /** Avança o stream-time com uma observação estável de outro filme. */
        void advanceTo(double hours) { send(obs(FILLER, hours, 1, 5, 1)); }

        List<TestRecord<String, MovieAlertEvent>> records(String type) {
            received.addAll(output.readRecordsToList());
            return received.stream().filter(r -> type == null || type.equals(r.value().eventType())).toList();
        }

        List<MovieAlertEvent> events() { return records(null).stream().map(TestRecord::value).toList(); }
        List<MovieAlertEvent> events(String type) { return records(type).stream().map(TestRecord::value).toList(); }
        List<MovieAlertEvent> events(String type, int movieId) {
            return events(type).stream().filter(e -> e.movieId() == movieId).toList();
        }

        @Override public void close() { driver.close(); }
    }
}
