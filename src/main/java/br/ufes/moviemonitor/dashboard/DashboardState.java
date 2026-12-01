package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;

import java.time.Instant;
import java.util.*;

/**
 * Projeção em memória, somente leitura, dos tópicos do ambiente ativo.
 *
 * O dashboard não aplica nenhuma regra CEP: apenas apresenta observações e eventos compostos produzidos
 * pelo Kafka Streams. Eventos são deduplicados por eventId, então uma repetição física (at-least-once)
 * não é contada duas vezes. O estado se perde ao reiniciar; é reconstruído relendo os tópicos.
 */
public final class DashboardState {
    public static final List<String> COMPOSITE_TYPES = List.of("MOVIE_TRENDING", "POPULARITY_SURGE",
            "MOVIE_RESURGENCE", "MOVIE_RECEPTION_DIVERGENCE");
    private static final int MAX_RECENT_EVENTS = 200;
    private static final int MAX_POPULARITY_POINTS = 120;
    private final Map<Integer, MovieRow> movies = new HashMap<>();
    private final Set<String> seenEventIds = new HashSet<>();
    private final Set<Integer> trendingMovieIds = new HashSet<>();
    private final Map<Integer, Set<String>> streamSignals = new HashMap<>();
    private final Map<String, Long> eventCounts = new LinkedHashMap<>();
    private final Deque<EventRow> recentEvents = new ArrayDeque<>();
    private final Deque<PopularityPoint> popularityHistory = new ArrayDeque<>();
    private long observations;
    private long compositeEvents;
    private long duplicatesIgnored;
    private long eventSequence;

    public DashboardState() {
        for (String type : COMPOSITE_TYPES) eventCounts.put(type, 0L);
    }

    public synchronized void accept(MovieEvent event) {
        // Mesmo contrato aceito pelo Kafka Streams: só observações v2 da fonte deste ambiente.
        if (event.schemaVersion() != MovieEvent.SCHEMA_VERSION || !Config.SOURCE.equals(event.source())) return;
        if (!firstTime(event.eventId())) return;
        observations++;
        MovieRow row = movies.computeIfAbsent(event.movieId(), ignored -> new MovieRow(event.movieId()));
        row.update(event);
        popularityHistory.addLast(new PopularityPoint(event.timestamp(), event.title(), event.popularity()));
        while (popularityHistory.size() > MAX_POPULARITY_POINTS) popularityHistory.removeFirst();
    }

    public synchronized void accept(MovieAlertEvent event) {
        if (!firstTime(event.eventId())) return;
        compositeEvents++;
        eventCounts.merge(event.eventType(), 1L, Long::sum);
        if ("MOVIE_TRENDING".equals(event.eventType())) trendingMovieIds.add(event.movieId());
        streamSignals.computeIfAbsent(event.movieId(), ignored -> new LinkedHashSet<>()).add(event.eventType());
        recentEvents.addFirst(new EventRow(++eventSequence, event.eventId(), event.eventType(), event.movieId(),
                event.title(), event.timestamp(), event.details()));
        while (recentEvents.size() > MAX_RECENT_EVENTS) recentEvents.removeLast();
    }

    /** Sem eventId (contrato inválido) o evento é exibido; com eventId repetido é ignorado. */
    private boolean firstTime(String eventId) {
        if (eventId == null || seenEventIds.add(eventId)) return true;
        duplicatesIgnored++;
        return false;
    }

    public synchronized Overview overview() {
        return new Overview(Config.MODE, Config.SOURCE, Config.MOVIE_TOPIC, Config.DERIVED_TOPIC, movies.size(),
                observations, compositeEvents, trendingMovieIds.size(), duplicatesIgnored,
                Collections.unmodifiableMap(new LinkedHashMap<>(eventCounts)), Instant.now());
    }

    public synchronized List<MovieView> movies() {
        return movies.values().stream().map(MovieRow::view)
                .sorted(Comparator.comparing(MovieView::title, String.CASE_INSENSITIVE_ORDER))
                .toList();
    }

    /** Eventos mais recentes primeiro pelo tempo de negócio (a chegada entre partições não segue essa ordem). */
    public synchronized List<EventRow> events() {
        return recentEvents.stream()
                .sorted(Comparator.comparing(EventRow::timestamp, Comparator.nullsLast(Comparator.reverseOrder()))
                        .thenComparing(EventRow::id, Comparator.reverseOrder()))
                .toList();
    }
    public synchronized List<PopularityPoint> popularityHistory() { return List.copyOf(popularityHistory); }

    public record Overview(String mode, String source, String inputTopic, String outputTopic, int moviesTracked,
                           long observations, long compositeEvents, int trendingMovies, long duplicatesIgnored,
                           Map<String, Long> eventsByType, Instant updatedAt) {}
    public record MovieView(int movieId, String title, String releaseDate, double rating, int voteCount,
                            double popularity, boolean trending, List<String> streamSignals,
                            Instant lastUpdate, Instant receivedAt) {}
    public record EventRow(long id, String eventId, String type, int movieId, String title, Instant timestamp,
                           Map<String, Object> details) {}
    public record PopularityPoint(Instant timestamp, String title, double popularity) {}

    private final class MovieRow {
        private final int movieId;
        private String title;
        private String releaseDate;
        private double rating;
        private int voteCount;
        private double popularity;
        private Instant lastUpdate;
        private Instant receivedAt;

        private MovieRow(int movieId) { this.movieId = movieId; }

        /** Mantém a observação mais recente pelo event-time, mesmo se as mensagens chegarem fora de ordem. */
        private void update(MovieEvent event) {
            receivedAt = Instant.now();
            if (lastUpdate != null && event.timestamp() != null && event.timestamp().isBefore(lastUpdate)) return;
            title = event.title();
            releaseDate = event.releaseDate();
            rating = event.rating();
            voteCount = event.voteCount();
            popularity = event.popularity();
            lastUpdate = event.timestamp();
        }

        private MovieView view() {
            return new MovieView(movieId, title, releaseDate, rating, voteCount, popularity,
                    trendingMovieIds.contains(movieId), List.copyOf(streamSignals.getOrDefault(movieId, Set.of())),
                    lastUpdate, receivedAt);
        }
    }
}
