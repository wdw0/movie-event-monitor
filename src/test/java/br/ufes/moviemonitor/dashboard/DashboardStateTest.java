package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class DashboardStateTest {
    @Test void countsMoviesAndInterestSignalsFromObservedEvents() {
        var state = new DashboardState();
        state.accept(movie(4, "First Film", 8.2, 42, 90));

        var overview = state.overview();
        assertEquals(1, overview.moviesTracked());
        assertEquals(1, overview.newMovies());
        assertEquals(1, overview.eventsByType().get("HIGH_RATING"));
        assertEquals(1, overview.eventsByType().get("HIGH_POPULARITY"));
        assertTrue(state.movies().get(0).isNew());
        assertTrue(state.movies().get(0).highRating());
        assertTrue(state.movies().get(0).highPopularity());
    }

    @Test void recordsDerivedTrendingEventForMovie() {
        var state = new DashboardState();
        state.accept(movie(7, "Rising Film", 7.0, 100, 20));
        state.accept(new MovieAlertEvent("MOVIE_TRENDING", 7, "Rising Film",
                Instant.parse("2026-09-25T12:00:00Z"), java.util.Map.of("rule", "test")));

        assertEquals(1, state.overview().trendingMovies());
        assertTrue(state.movies().get(0).trending());
        assertEquals("MOVIE_TRENDING", state.events().get(0).type());
    }

    @Test void doesNotCountTheSameMovieAsNewTwice() {
        var state = new DashboardState();
        state.accept(movie(4, "First Film", 6.0, 12, 20));
        state.accept(movie(4, "First Film", 6.2, 14, 21));
        assertEquals(1, state.overview().newMovies());
    }

    private MovieEvent movie(int id, String title, double rating, int votes, double popularity) {
        return new MovieEvent(MovieEvent.TYPE, id, title, "2026-09-20", rating, votes, popularity, Instant.EPOCH);
    }
}
