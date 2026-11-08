package br.ufes.moviemonitor.consumer;

import br.ufes.moviemonitor.config.*;
import br.ufes.moviemonitor.model.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.*;
import java.util.function.Predicate;

public final class InterestConsumer {
    public enum Mode {
        RATING("movie-rating-monitor", "HIGH_RATING"),
        POPULARITY("movie-popularity-monitor", "HIGH_POPULARITY"),
        RELEASE("movie-release-monitor", "NEW_MOVIE");

        private final String group;
        private final String situation;

        Mode(String group, String situation) {
            this.group = group;
            this.situation = situation;
        }
    }

    private record Received(ConsumerRecord<String, String> source, MovieEvent event) {}

    public static void run(Mode mode) throws Exception {
        double ratingThreshold = Config.decimal("HIGH_RATING_THRESHOLD", 8.0), popularityThreshold = Config.decimal("HIGH_POPULARITY_THRESHOLD", 80.0);
        Map<Integer, MovieState> seen = new HashMap<>(); var parse = Json.reader(MovieEvent.class);
        Predicate<MovieEvent> rule = switch (mode) {
            case RATING -> e -> InterestRules.highRating(e, ratingThreshold);
            case POPULARITY -> e -> InterestRules.highPopularity(e, popularityThreshold);
            case RELEASE -> e -> InterestRules.newMovie(e, seen);
        };
        try (var consumer = KafkaSupport.consumer(mode.group)) {
            consumer.subscribe(List.of(Config.MOVIE_TOPIC)); System.out.println("Group " + mode.group + " subscribed to " + Config.MOVIE_TOPIC);
            KafkaSupport.consumeLoop(consumer, records -> records
                    .map(record -> new Received(record, parse.apply(record.value())))
                    .filter(received -> rule.test(received.event()))
                    .forEach(received -> print(mode, received)));
        }
    }

    private static void print(Mode mode, Received received) {
        MovieEvent e = received.event();
        System.out.printf("[%s] %s | rating %.1f | popularity %.1f | votes %d | release %s (partition=%d offset=%d)%n", mode.situation, e.title(), e.rating(), e.popularity(), e.voteCount(), e.releaseDate(), received.source().partition(), received.source().offset());
    }
}
