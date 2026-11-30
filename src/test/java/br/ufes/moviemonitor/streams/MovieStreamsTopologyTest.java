package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class MovieStreamsTopologyTest {
    private static final Instant BASE = Instant.parse("2026-12-01T12:00:00Z");

    @Test void emitsPartOneTrendingCompositeEvent() {
        try (var test = new TestRig()) {
            test.input.pipeInput("101", movie(101, 7.0, 100, 20, BASE), BASE);
            test.input.pipeInput("101", movie(101, 7.7, 230, 27, BASE.plusSeconds(1)), BASE.plusSeconds(1));
            assertTrue(test.output.readValuesToList().stream().anyMatch(e -> "MOVIE_TRENDING".equals(e.eventType())));
        }
    }

    @Test void emitsPopularitySurgeWithinWindow() {
        try (var test = new TestRig()) {
            test.input.pipeInput("102", movie(102, 6.5, 100, 20, BASE), BASE);
            test.input.pipeInput("102", movie(102, 6.5, 110, 52, BASE.plusSeconds(1)), BASE.plusSeconds(1));
            assertTrue(test.output.readValuesToList().stream().anyMatch(e -> "POPULARITY_SURGE".equals(e.eventType())));
        }
    }

    @Test void emitsHighRatingStreakAfterThreeObservations() {
        try (var test = new TestRig()) {
            test.input.pipeInput("103", movie(103, 8.2, 100, 30, BASE), BASE);
            test.input.pipeInput("103", movie(103, 8.3, 110, 32, BASE.plusSeconds(1)), BASE.plusSeconds(1));
            test.input.pipeInput("103", movie(103, 8.4, 120, 34, BASE.plusSeconds(2)), BASE.plusSeconds(2));
            assertEquals(1, test.output.readValuesToList().stream()
                    .filter(e -> "HIGH_RATING_STREAK".equals(e.eventType())).count());
        }
    }

    @Test void joinsOverlappingPopularityAndRatingEpisodes() {
        try (var test = new TestRig()) {
            test.input.pipeInput("104", movie(104, 7.0, 100, 90, BASE), BASE);
            test.input.pipeInput("104", movie(104, 8.2, 120, 95, BASE.plusSeconds(1)), BASE.plusSeconds(1));
            test.input.pipeInput("104", movie(104, 8.4, 140, 30, BASE.plusSeconds(2)), BASE.plusSeconds(2));
            test.input.pipeInput("104", movie(104, 7.0, 150, 20, BASE.plusSeconds(3)), BASE.plusSeconds(3));
            List<MovieAlertEvent> events = test.output.readValuesToList();
            MovieAlertEvent overlap = events.stream()
                    .filter(e -> "POPULARITY_RATING_OVERLAP".equals(e.eventType())).findFirst().orElse(null);
            assertNotNull(overlap);
            assertEquals("OVERLAPS", overlap.details().get("allenRelation"));
        }
    }

    private static MovieEvent movie(int id, double rating, int votes, double popularity) {
        return movie(id, rating, votes, popularity, BASE);
    }

    private static MovieEvent movie(int id, double rating, int votes, double popularity, Instant timestamp) {
        return new MovieEvent(MovieEvent.TYPE, id, "Test movie " + id, "2026-09-20", rating, votes, popularity, timestamp);
    }

    private static final class TestRig implements AutoCloseable {
        private final TopologyTestDriver driver;
        private final TestInputTopic<String, MovieEvent> input;
        private final TestOutputTopic<String, MovieAlertEvent> output;

        private TestRig() {
            Properties properties = new Properties();
            properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "movie-streams-test");
            properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
            properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
            properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
            driver = new TopologyTestDriver(MovieStreamsTopology.build(), properties);
            var movieSerde = new JsonSerde<>(MovieEvent.class).serde();
            var alertSerde = new JsonSerde<>(MovieAlertEvent.class).serde();
            input = driver.createInputTopic(Config.MOVIE_TOPIC, Serdes.String().serializer(), movieSerde.serializer());
            output = driver.createOutputTopic(Config.DERIVED_TOPIC, Serdes.String().deserializer(), alertSerde.deserializer());
        }

        @Override public void close() { driver.close(); }
    }
}
