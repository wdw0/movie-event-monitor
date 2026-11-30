package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;

import java.time.Instant;
import java.util.*;

/** In-memory, read-only view of events observed by the independent dashboard group. */
public final class DashboardState {
    private static final int MAX_RECENT_EVENTS = 150;
    private static final int MAX_POPULARITY_POINTS = 120;
    private final double ratingThreshold = Config.decimal("HIGH_RATING_THRESHOLD", 8.0);
    private final double popularityThreshold = Config.decimal("HIGH_POPULARITY_THRESHOLD", 80.0);
    private final Map<Integer, MovieRow> movies = new HashMap<>();
    private final Set<Integer> newMovieIds = new HashSet<>();
    private final Set<Integer> trendingMovieIds = new HashSet<>();
    private final Map<Integer, Set<String>> streamSignals = new HashMap<>();
    private final Map<String, Long> eventCounts = new LinkedHashMap<>();
    private final Deque<EventRow> recentEvents = new ArrayDeque<>();
    private final Deque<PopularityPoint> popularityHistory = new ArrayDeque<>();
    private long eventSequence;

    public DashboardState() {
        for (String type : List.of("MOVIE_UPDATE", "HIGH_RATING", "HIGH_POPULARITY", "NEW_MOVIE", "MOVIE_TRENDING",
                "POPULARITY_SURGE", "HIGH_RATING_STREAK", "POPULARITY_RATING_OVERLAP"))
            eventCounts.put(type, 0L);
    }

    public synchronized void accept(MovieEvent event) {
        boolean firstSeen = !movies.containsKey(event.movieId());
        MovieRow row = movies.computeIfAbsent(event.movieId(), ignored -> new MovieRow(event));
        row.update(event);
        addEvent("MOVIE_UPDATE", event.movieId(), event.title(), "Movie observation", event.timestamp());
        popularityHistory.addLast(new PopularityPoint(event.timestamp(), event.title(), event.popularity()));
        while (popularityHistory.size() > MAX_POPULARITY_POINTS) popularityHistory.removeFirst();

        if (firstSeen) {
            newMovieIds.add(event.movieId());
            addEvent("NEW_MOVIE", event.movieId(), event.title(), "First observation in this stream", event.timestamp());
        }
        if (event.rating() >= ratingThreshold) {
            addEvent("HIGH_RATING", event.movieId(), event.title(), "Rating " + event.rating() + " meets threshold " + ratingThreshold, event.timestamp());
        }
        if (event.popularity() >= popularityThreshold) {
            addEvent("HIGH_POPULARITY", event.movieId(), event.title(), "Popularity " + event.popularity() + " meets threshold " + popularityThreshold, event.timestamp());
        }
        row.isNew = newMovieIds.contains(event.movieId());
        row.isTrending = trendingMovieIds.contains(event.movieId());
    }

    public synchronized void accept(MovieAlertEvent event) {
        if ("MOVIE_TRENDING".equals(event.eventType())) trendingMovieIds.add(event.movieId());
        streamSignals.computeIfAbsent(event.movieId(), ignored -> new LinkedHashSet<>()).add(event.eventType());
        MovieRow row = movies.get(event.movieId());
        if (row != null && "MOVIE_TRENDING".equals(event.eventType())) row.isTrending = true;
        addEvent(event.eventType(), event.movieId(), event.title(), String.valueOf(event.details()), event.timestamp());
    }

    public synchronized Overview overview() {
        return new Overview(movies.size(), eventSequence, trendingMovieIds.size(), newMovieIds.size(),
                Collections.unmodifiableMap(new LinkedHashMap<>(eventCounts)), Instant.now());
    }

    public synchronized List<MovieView> movies() {
        return movies.values().stream().map(MovieRow::view)
                .sorted(Comparator.comparing(MovieView::title, String.CASE_INSENSITIVE_ORDER))
                .toList();
    }

    public synchronized List<EventRow> events() { return List.copyOf(recentEvents); }
    public synchronized List<PopularityPoint> popularityHistory() { return List.copyOf(popularityHistory); }

    private void addEvent(String type, int movieId, String title, String summary, Instant timestamp) {
        eventSequence++;
        eventCounts.compute(type, (ignored, count) -> count == null ? 1L : count + 1L);
        if (Set.of("MOVIE_UPDATE", "HIGH_RATING", "HIGH_POPULARITY").contains(type)) return;
        recentEvents.addFirst(new EventRow(eventSequence, type, movieId, title, summary,
                timestamp == null ? Instant.now() : timestamp));
        while (recentEvents.size() > MAX_RECENT_EVENTS) recentEvents.removeLast();
    }

    public record Overview(int moviesTracked, long eventsObserved, int trendingMovies, int newMovies,
                           Map<String, Long> eventsByType, Instant updatedAt) {}
    public record MovieView(int movieId, String title, String releaseDate, double rating, int voteCount,
                            double popularity, boolean highRating, boolean highPopularity,
                            boolean isNew, boolean trending, List<String> streamSignals, Instant lastUpdate) {}
    public record EventRow(long id, String type, int movieId, String title, String summary, Instant timestamp) {}
    public record PopularityPoint(Instant timestamp, String title, double popularity) {}

    private final class MovieRow {
        private final int movieId;
        private String title;
        private String releaseDate;
        private double rating;
        private int voteCount;
        private double popularity;
        private Instant lastUpdate;
        private boolean isNew;
        private boolean isTrending;

        private MovieRow(MovieEvent event) {
            this.movieId = event.movieId();
            update(event);
        }

        private void update(MovieEvent event) {
            title = event.title();
            releaseDate = event.releaseDate();
            rating = event.rating();
            voteCount = event.voteCount();
            popularity = event.popularity();
            lastUpdate = event.timestamp();
        }

        private MovieView view() {
            return new MovieView(movieId, title, releaseDate, rating, voteCount, popularity,
                    rating >= ratingThreshold, popularity >= popularityThreshold, isNew, isTrending,
                    List.copyOf(streamSignals.getOrDefault(movieId, Set.of())), lastUpdate);
        }
    }
}
