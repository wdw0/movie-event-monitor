package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.streams.model.MovieInterval;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class AllenIntervalAlgebraTest {
    private static final Instant BASE = Instant.parse("2026-12-01T12:00:00Z");

    @Test void detectsAllenOverlapsRelation() {
        var popularity = new MovieInterval(1, "Film", BASE, BASE.plusSeconds(20));
        var rating = new MovieInterval(1, "Film", BASE.plusSeconds(10), BASE.plusSeconds(30));
        assertTrue(AllenIntervalAlgebra.overlaps(popularity, rating));
    }

    @Test void doesNotCallDisjointIntervalsOverlapping() {
        var popularity = new MovieInterval(1, "Film", BASE, BASE.plusSeconds(10));
        var rating = new MovieInterval(1, "Film", BASE.plusSeconds(10), BASE.plusSeconds(20));
        assertFalse(AllenIntervalAlgebra.overlaps(popularity, rating));
    }

    @Test void requiresTheFirstIntervalToStartAndEndFirst() {
        var popularity = new MovieInterval(1, "Film", BASE.plusSeconds(10), BASE.plusSeconds(30));
        var rating = new MovieInterval(1, "Film", BASE, BASE.plusSeconds(20));
        assertFalse(AllenIntervalAlgebra.overlaps(popularity, rating));
    }
}
