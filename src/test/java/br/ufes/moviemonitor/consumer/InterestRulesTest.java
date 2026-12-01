package br.ufes.moviemonitor.consumer;

import br.ufes.moviemonitor.model.*;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.HashMap;
import static org.junit.jupiter.api.Assertions.*;

class InterestRulesTest {
    private MovieEvent event(int id, double rating, int votes, double popularity) {
        return MovieEvent.observation("SIMULATION", id, "Film", "2026-01-01", rating, votes, popularity, Instant.EPOCH, java.util.List.of());
    }
    @Test void detectsHighRatingAtThreshold() { assertTrue(InterestRules.highRating(event(1, 8, 10, 12), 8)); }
    @Test void detectsHighPopularityAtThreshold() { assertTrue(InterestRules.highPopularity(event(1, 5, 10, 80), 80)); }
    @Test void detectsFirstObservationOnly() { var seen = new HashMap<Integer, MovieState>(); var e = event(1, 5, 2, 3); assertTrue(InterestRules.newMovie(e, seen)); assertFalse(InterestRules.newMovie(e, seen)); }
    @Test void detectsTrendingWhenAllThreeMetricsIncrease() {
        assertTrue(InterestRules.trending(new MovieState(7, 100, 20), event(1, 7.6, 250, 26), 5, 100, .5));
    }
    @Test void detectsTrendingWhenTwoMetricsIncrease() {
        assertTrue(InterestRules.trending(new MovieState(7, 100, 20), event(1, 7.6, 120, 26), 5, 100, .5));
    }
    @Test void doesNotDetectTrendingWhenOnlyOneMetricIncreases() {
        assertFalse(InterestRules.trending(new MovieState(7, 100, 20), event(1, 7.6, 120, 22), 5, 100, .5));
    }
}
