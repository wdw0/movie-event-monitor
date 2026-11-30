package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.model.MovieEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class SyntheticMovieGeneratorTest {
    @Test void producesStableCatalogAndReproducibleSignalSequences() {
        var generator = new SyntheticMovieGenerator();
        Instant timestamp = Instant.parse("2026-12-01T12:00:00Z");
        var first = generator.nextBatch(0, timestamp);
        var second = generator.nextBatch(0, timestamp);

        assertEquals(24, first.size());
        assertEquals(24, first.stream().map(MovieEvent::movieId).collect(Collectors.toSet()).size());
        assertEquals(first, second);
        assertTrue(first.stream().allMatch(event -> MovieEvent.TYPE.equals(event.eventType())));
        assertTrue(first.stream().anyMatch(event -> "Dune: Part Two".equals(event.title())));
        assertTrue(first.stream().anyMatch(event -> "Oppenheimer".equals(event.title())));
    }

    @Test void includesDeterministicExamplesForEveryStreamsRule() {
        var generator = new SyntheticMovieGenerator();
        Map<Integer, MovieEvent> first = generator.nextBatch(0, Instant.EPOCH).stream()
                .collect(Collectors.toMap(MovieEvent::movieId, Function.identity()));
        Map<Integer, MovieEvent> surge = generator.nextBatch(2, Instant.EPOCH.plusSeconds(2)).stream()
                .collect(Collectors.toMap(MovieEvent::movieId, Function.identity()));
        Map<Integer, MovieEvent> overlap = generator.nextBatch(1, Instant.EPOCH.plusSeconds(1)).stream()
                .collect(Collectors.toMap(MovieEvent::movieId, Function.identity()));

        assertTrue(surge.get(7101).popularity() - first.get(7101).popularity() >= 10);
        assertTrue(overlap.get(7301).rating() >= 8.0);
        assertTrue(overlap.get(7301).popularity() >= 80.0);
    }
}
