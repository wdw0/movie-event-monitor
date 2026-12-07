package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DashboardStateTest {
    private static final Instant T0 = Instant.parse("2026-01-05T00:00:00Z");

    @Test void doesNotEvaluateRulesLocally() {
        var state = new DashboardState();
        state.accept(movie(4, 9.5, 99_999, 500, T0));    // valores "altos" não geram nada no dashboard
        assertEquals(1, state.overview().moviesTracked());
        assertEquals(0, state.overview().compositeEvents());
        assertTrue(state.events().isEmpty());
        assertFalse(state.movies().get(0).trending());
    }

    @Test void countsEachLogicalEventOnceByEventId() {
        var state = new DashboardState();
        state.accept(movie(7, 7.0, 100, 20, T0));
        state.accept(movie(7, 7.0, 100, 20, T0));        // mesma observação repetida
        var trending = alert("MOVIE_TRENDING", "MOVIE_TRENDING:SIMULATION:7:1");
        state.accept(trending);
        state.accept(trending);                          // repetição física (at-least-once)
        state.accept(alert("POPULARITY_SURGE", "POPULARITY_SURGE:SIMULATION:7:1"));

        var overview = state.overview();
        assertEquals(1, overview.observations());
        assertEquals(2, overview.compositeEvents());
        assertEquals(2, overview.duplicatesIgnored());
        assertEquals(1, overview.eventsByType().get("MOVIE_TRENDING"));
        assertEquals(1, overview.trendingMovies());
        assertTrue(state.movies().get(0).trending());
        assertEquals(List.of("MOVIE_TRENDING", "POPULARITY_SURGE"), state.movies().get(0).streamSignals());
    }

    @Test void ignoresOldContractsAndObservationsFromTheOtherEnvironment() {
        var state = new DashboardState();
        state.accept(new MovieEvent(MovieEvent.TYPE, 1, "Old", null, 7, 10, 10, T0, List.of(), null, 0, null));
        state.accept(MovieEvent.observation("TMDB", 2, "Real", null, 7, 10, 10, T0, List.of()));
        assertEquals(0, state.overview().moviesTracked(), "o modo padrão dos testes é sim");
    }

    @Test void keepsTheLatestObservationByEventTime() {
        var state = new DashboardState();
        state.accept(movie(4, 7.0, 100, 30, T0.plusSeconds(3600)));
        state.accept(movie(4, 6.0, 90, 10, T0));         // chega atrasada
        assertEquals(30, state.movies().get(0).popularity());
    }

    @Test void compositeEventArrivingBeforeAnyObservationIsKept() {
        var state = new DashboardState();
        state.accept(alert("MOVIE_RESURGENCE", "MOVIE_RESURGENCE:SIMULATION:9:1:2"));
        assertEquals(1, state.events().size());
        state.accept(movie(9, 7.0, 100, 50, T0));
        assertEquals(List.of("MOVIE_RESURGENCE"), state.movies().get(0).streamSignals());
    }

    private static MovieEvent movie(int id, double rating, int votes, double popularity, Instant at) {
        return MovieEvent.observation("SIMULATION", id, "Film " + id, "2025-01-01", rating, votes, popularity, at, List.of());
    }

    private static MovieAlertEvent alert(String type, String id) {
        int movieId = Integer.parseInt(id.split(":")[2]);
        return new MovieAlertEvent(type, movieId, "Film " + movieId, T0, Map.of("evidence", "test"), id, 2, "SIMULATION", Instant.now());
    }
}
