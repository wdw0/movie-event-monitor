package br.ufes.moviemonitor.consumer;

import br.ufes.moviemonitor.config.*;
import br.ufes.moviemonitor.model.*;
import java.util.*;

public final class EventAnalyzer {
    public static void main(String[] args) throws Exception {
        Map<Integer, MovieState> previous = new HashMap<>(); var parse = Json.reader(MovieEvent.class);
        double popDelta = Config.decimal("TREND_POPULARITY_INCREASE", 5.0), ratingDelta = Config.decimal("TREND_RATING_INCREASE", 0.5);
        int voteDelta = Config.integer("TREND_VOTE_INCREASE", 100);
        try (var consumer = KafkaSupport.consumer("movie-event-analyzer"); var producer = KafkaSupport.producer()) {
            consumer.subscribe(List.of(Config.MOVIE_TOPIC)); System.out.println("EventAnalyzer consumes " + Config.MOVIE_TOPIC + " and produces " + Config.DERIVED_TOPIC);
            KafkaSupport.consumeLoop(consumer, records -> records
                    .map(record -> parse.apply(record.value()))
                    .flatMap(now -> Optional.ofNullable(previous.put(now.movieId(), MovieState.from(now)))
                            .filter(old -> InterestRules.trending(old, now, popDelta, voteDelta, ratingDelta))
                            .map(old -> new DerivedEvent(DerivedEvent.TRENDING, now.movieId(), now.title(), old.rating(), now.rating(), old.voteCount(), now.voteCount(), old.popularity(), now.popularity(), now.timestamp()))
                            .stream())
                    .forEach(derived -> {
                        KafkaSupport.sendAndWait(producer, Config.DERIVED_TOPIC, Integer.toString(derived.movieId()), Json.write(derived));
                        System.out.printf("Derived MOVIE_TRENDING: %s%n", derived.title());
                    }));
        }
    }
}
