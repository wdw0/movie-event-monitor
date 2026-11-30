package br.ufes.moviemonitor.streams.model;

import br.ufes.moviemonitor.model.MovieEvent;
import java.time.Instant;

public record MetricEpisodeState(boolean active, Instant openedAt, String title, int movieId,
                                 MovieInterval completed) {
    public static MetricEpisodeState initial(boolean isActive, MovieEvent event) {
        return new MetricEpisodeState(isActive, isActive ? time(event) : null, event.title(), event.movieId(), null);
    }

    public MetricEpisodeState advance(boolean isActive, MovieEvent event) {
        Instant timestamp = time(event);
        if (!active && isActive) {
            return new MetricEpisodeState(true, timestamp, event.title(), event.movieId(), null);
        }
        if (active && !isActive) {
            MovieInterval interval = openedAt != null && openedAt.isBefore(timestamp)
                    ? new MovieInterval(event.movieId(), event.title(), openedAt, timestamp) : null;
            return new MetricEpisodeState(false, null, event.title(), event.movieId(), interval);
        }
        return new MetricEpisodeState(active, openedAt, event.title(), event.movieId(), null);
    }

    private static Instant time(MovieEvent event) {
        return event.timestamp() == null ? Instant.now() : event.timestamp();
    }
}
