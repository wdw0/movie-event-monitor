package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.consumer.InterestRules;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.model.MovieState;
import br.ufes.moviemonitor.streams.model.*;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

public final class MovieStreamsTopology {
    private static final JsonSerde<MovieEvent> MOVIE_SERDE = new JsonSerde<>(MovieEvent.class);
    private static final JsonSerde<MovieAlertEvent> ALERT_SERDE = new JsonSerde<>(MovieAlertEvent.class);
    private static final JsonSerde<TrendState> TREND_STATE_SERDE = new JsonSerde<>(TrendState.class);
    private static final JsonSerde<PopularityWindowState> POPULARITY_STATE_SERDE = new JsonSerde<>(PopularityWindowState.class);
    private static final JsonSerde<RatingStreakState> STREAK_STATE_SERDE = new JsonSerde<>(RatingStreakState.class);
    private static final JsonSerde<MetricEpisodeState> EPISODE_STATE_SERDE = new JsonSerde<>(MetricEpisodeState.class);
    private static final JsonSerde<MovieInterval> INTERVAL_SERDE = new JsonSerde<>(MovieInterval.class);

    private MovieStreamsTopology() {}

    public static Topology build() {
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, MovieEvent> observations = builder.stream(Config.MOVIE_TOPIC,
                        Consumed.with(Serdes.String(), MOVIE_SERDE.serde()))
                .filter((key, movie) -> movie != null && movie.eventType() != null
                        && MovieEvent.TYPE.equals(movie.eventType()) && movie.movieId() > 0)
                .map((key, movie) -> KeyValue.pair(Integer.toString(movie.movieId()), movie));

        addTrendingTopology(observations);
        addPopularitySurgeTopology(observations);
        addRatingStreakTopology(observations);
        addAllenOverlapTopology(observations);
        return builder.build();
    }

    private static void addTrendingTopology(KStream<String, MovieEvent> observations) {
        double popularityDelta = Config.decimal("TREND_POPULARITY_INCREASE", 5.0);
        int voteDelta = Config.integer("TREND_VOTE_INCREASE", 100);
        double ratingDelta = Config.decimal("TREND_RATING_INCREASE", 0.5);
        KTable<String, TrendState> state = observations.groupByKey(
                        Grouped.with(Serdes.String(), MOVIE_SERDE.serde()))
                .aggregate(
                        () -> new TrendState(null, null),
                        (movieId, current, previousState) -> {
                            if (previousState == null || previousState.previous() == null)
                                return new TrendState(current, null);
                            MovieEvent previous = previousState.previous();
                            MovieAlertEvent alert = InterestRules.trending(MovieState.from(previous), current,
                                    popularityDelta, voteDelta, ratingDelta)
                                    ? new MovieAlertEvent("MOVIE_TRENDING", current.movieId(), current.title(), current.timestamp(),
                                    Map.of("previousRating", previous.rating(), "currentRating", current.rating(),
                                            "previousVoteCount", previous.voteCount(), "currentVoteCount", current.voteCount(),
                                            "previousPopularity", previous.popularity(), "currentPopularity", current.popularity()))
                                    : null;
                            return new TrendState(current, alert);
                        },
                        Materialized.<String, TrendState, KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("movie-trend-state")
                                .withKeySerde(Serdes.String()).withValueSerde(TREND_STATE_SERDE.serde()).withCachingDisabled());

        state.toStream().filter((movieId, value) -> value != null && value.alert() != null)
                .mapValues(TrendState::alert).to(Config.DERIVED_TOPIC,
                        Produced.with(Serdes.String(), ALERT_SERDE.serde()));
    }

    private static void addPopularitySurgeTopology(KStream<String, MovieEvent> observations) {
        double factor = Config.decimal("POPULARITY_SURGE_FACTOR", 1.5);
        double minimumDelta = Config.decimal("POPULARITY_SURGE_MIN_DELTA", 10.0);
        Duration window = Duration.ofMillis(Config.integer("CEP_WINDOW_MS", 300_000));
        KTable<Windowed<String>, PopularityWindowState> state = observations
                .groupByKey(Grouped.with(Serdes.String(), MOVIE_SERDE.serde()))
                .windowedBy(TimeWindows.ofSizeAndGrace(window, Duration.ofSeconds(2)))
                .aggregate(
                        () -> new PopularityWindowState(0, 0, 0, false, null),
                        (movieId, movie, old) -> {
                            double baseline = old.observations() == 0 ? movie.popularity() : old.baseline();
                            double peak = Math.max(old.peak(), movie.popularity());
                            boolean crossed = !old.alertEmitted()
                                    && peak - baseline >= minimumDelta
                                    && peak >= baseline * factor;
                            MovieAlertEvent alert = crossed ? new MovieAlertEvent("POPULARITY_SURGE", movie.movieId(),
                                    movie.title(), movie.timestamp(), Map.of("baseline", baseline, "peak", peak,
                                    "windowMs", window.toMillis(), "factor", factor)) : null;
                            return new PopularityWindowState(old.observations() + 1, baseline, peak,
                                    old.alertEmitted() || crossed, alert);
                        },
                        Materialized.<String, PopularityWindowState, WindowStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("movie-popularity-surge-windows")
                                .withKeySerde(Serdes.String()).withValueSerde(POPULARITY_STATE_SERDE.serde()).withCachingDisabled());

        state.toStream().filter((windowedId, value) -> value.alert() != null)
                .map((windowedId, value) -> KeyValue.<String, MovieAlertEvent>pair(windowedId.key(), value.alert()))
                .to(Config.DERIVED_TOPIC, Produced.with(Serdes.String(), ALERT_SERDE.serde()));
    }

    private static void addRatingStreakTopology(KStream<String, MovieEvent> observations) {
        double threshold = Config.decimal("HIGH_RATING_THRESHOLD", 8.0);
        int minimumEvents = Config.integer("RATING_STREAK_MIN_EVENTS", 3);
        Duration window = Duration.ofMillis(Config.integer("CEP_WINDOW_MS", 300_000));
        KTable<Windowed<String>, RatingStreakState> state = observations
                .filter((movieId, movie) -> movie.rating() >= threshold)
                .groupByKey(Grouped.with(Serdes.String(), MOVIE_SERDE.serde()))
                .windowedBy(TimeWindows.ofSizeAndGrace(window, Duration.ofSeconds(2)))
                .aggregate(
                        () -> new RatingStreakState(0, false, null),
                        (movieId, movie, old) -> {
                            int count = old.consecutiveHighRatings() + 1;
                            boolean crossed = !old.alertEmitted() && count >= minimumEvents;
                            MovieAlertEvent alert = crossed ? new MovieAlertEvent("HIGH_RATING_STREAK", movie.movieId(),
                                    movie.title(), movie.timestamp(), Map.of("highRatingObservations", count,
                                    "requiredObservations", minimumEvents, "windowMs", window.toMillis())) : null;
                            return new RatingStreakState(count, old.alertEmitted() || crossed, alert);
                        },
                        Materialized.<String, RatingStreakState, WindowStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("movie-rating-streak-windows")
                                .withKeySerde(Serdes.String()).withValueSerde(STREAK_STATE_SERDE.serde()).withCachingDisabled());

        state.toStream().filter((windowedId, value) -> value.alert() != null)
                .map((windowedId, value) -> KeyValue.<String, MovieAlertEvent>pair(windowedId.key(), value.alert()))
                .to(Config.DERIVED_TOPIC, Produced.with(Serdes.String(), ALERT_SERDE.serde()));
    }

    private static void addAllenOverlapTopology(KStream<String, MovieEvent> observations) {
        double ratingThreshold = Config.decimal("HIGH_RATING_THRESHOLD", 8.0);
        double popularityThreshold = Config.decimal("HIGH_POPULARITY_THRESHOLD", 80.0);
        var grouped = observations.groupByKey(Grouped.with(Serdes.String(), MOVIE_SERDE.serde()));

        KTable<String, MetricEpisodeState> popularityState = grouped.aggregate(
                () -> new MetricEpisodeState(false, null, "", 0, null),
                (movieId, movie, old) -> old == null
                        ? MetricEpisodeState.initial(movie.popularity() >= popularityThreshold, movie)
                        : old.advance(movie.popularity() >= popularityThreshold, movie),
                Materialized.<String, MetricEpisodeState, KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("movie-popularity-episode-state")
                        .withKeySerde(Serdes.String()).withValueSerde(EPISODE_STATE_SERDE.serde()).withCachingDisabled());
        KStream<String, MovieInterval> popularityIntervals = popularityState.toStream()
                .filter((movieId, state) -> state != null && state.completed() != null)
                .mapValues(MetricEpisodeState::completed);

        KTable<String, MetricEpisodeState> ratingState = grouped.aggregate(
                () -> new MetricEpisodeState(false, null, "", 0, null),
                (movieId, movie, old) -> old == null
                        ? MetricEpisodeState.initial(movie.rating() >= ratingThreshold, movie)
                        : old.advance(movie.rating() >= ratingThreshold, movie),
                Materialized.<String, MetricEpisodeState, KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("movie-rating-episode-state")
                        .withKeySerde(Serdes.String()).withValueSerde(EPISODE_STATE_SERDE.serde()).withCachingDisabled());
        KStream<String, MovieInterval> ratingIntervals = ratingState.toStream()
                .filter((movieId, state) -> state != null && state.completed() != null)
                .mapValues(MetricEpisodeState::completed);

        Duration joinWindow = Duration.ofMillis(Config.integer("ALLEN_JOIN_WINDOW_MS", 60_000));
        popularityIntervals.join(ratingIntervals,
                        (popularity, rating) -> AllenIntervalAlgebra.overlaps(popularity, rating)
                                ? new MovieAlertEvent("POPULARITY_RATING_OVERLAP", popularity.movieId(), popularity.title(),
                                rating.end(), Map.of("allenRelation", "OVERLAPS",
                                        "popularityStart", popularity.start(), "popularityEnd", popularity.end(),
                                        "ratingStart", rating.start(), "ratingEnd", rating.end()))
                                : null,
                        JoinWindows.ofTimeDifferenceWithNoGrace(joinWindow),
                        StreamJoined.with(Serdes.String(), INTERVAL_SERDE.serde(), INTERVAL_SERDE.serde()))
                .filter((movieId, alert) -> alert != null)
                .to(Config.DERIVED_TOPIC, Produced.with(Serdes.String(), ALERT_SERDE.serde()));
    }
}
