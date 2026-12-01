package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.streams.ObservationValidator;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class SyntheticMovieGeneratorTest {
    @Test void producesDeterministicValidChronologicalObservations() {
        var events = new SyntheticMovieGenerator().all();
        assertEquals(events, new SyntheticMovieGenerator().all(), "determinístico");
        assertEquals(SyntheticMovieGenerator.STEPS * 5, events.size());
        assertEquals(5, events.stream().map(MovieEvent::movieId).collect(Collectors.toSet()).size());
        for (int i = 1; i < events.size(); i++)
            assertFalse(events.get(i).timestamp().isBefore(events.get(i - 1).timestamp()), "ordem cronológica global");
        assertEquals(SyntheticMovieGenerator.START.plus(Duration.ofHours(122)), events.get(events.size() - 1).timestamp());
        for (MovieEvent e : events) {
            assertNull(ObservationValidator.rejectionReason(Integer.toString(e.movieId()), e, "SIMULATION"));
            assertTrue(e.title().startsWith("[SIM]"), "filmes fictícios claramente identificados");
        }
    }
}
