package br.ufes.moviemonitor.consumer;

import br.ufes.moviemonitor.config.*;
import br.ufes.moviemonitor.model.DerivedEvent;
import java.util.List;

public final class ActionConsumer {
    public static void main(String[] args) throws Exception {
        var parse = Json.reader(DerivedEvent.class);
        try (var consumer = KafkaSupport.consumer("movie-action-consumer")) {
            consumer.subscribe(List.of(Config.DERIVED_TOPIC)); System.out.println("ActionConsumer subscribed to " + Config.DERIVED_TOPIC);
            KafkaSupport.consumeLoop(consumer, records -> records
                    .map(record -> parse.apply(record.value()))
                    .forEach(ActionConsumer::print));
        }
    }

    private static void print(DerivedEvent e) {
        System.out.printf("========================================%nMOVIE TRENDING DETECTED%nMovie: %s%nRating: %.1f -> %.1f%nPopularity: %.1f -> %.1f%nVote Count: %d -> %d%n========================================%n", e.title(), e.previousRating(), e.currentRating(), e.previousPopularity(), e.currentPopularity(), e.previousVoteCount(), e.currentVoteCount());
    }
}
