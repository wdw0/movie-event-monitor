package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.streams.model.MovieInterval;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class AllenIntervalAlgebraTest {
    private static final Instant BASE = Instant.parse("2026-12-01T12:00:00Z");

    private static MovieInterval interval(long start, long end) {
        return new MovieInterval(1, "Film", BASE.plusSeconds(start), BASE.plusSeconds(end));
    }

    @Test void overlapsIsStrict() {
        var a = interval(0, 20);
        assertTrue(AllenIntervalAlgebra.overlaps(a, interval(10, 30)), "Overlaps");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(0, 20)), "Equals");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(20, 30)), "Meets");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(5, 15)), "During (B dentro de A)");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(-10, 10)), "Overlapped-by");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(30, 40)), "Before");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(0, 30)), "Starts");
        assertFalse(AllenIntervalAlgebra.overlaps(a, interval(10, 20)), "Finished-by");
    }

    @Test void beforeIsStrict() {
        var a = interval(0, 20);
        assertTrue(AllenIntervalAlgebra.before(a, interval(21, 30)), "Before");
        assertFalse(AllenIntervalAlgebra.before(a, interval(20, 30)), "Meets");
        assertFalse(AllenIntervalAlgebra.before(a, interval(10, 30)), "Overlaps");
        assertFalse(AllenIntervalAlgebra.before(interval(21, 30), a), "After");
    }
}
