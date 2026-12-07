package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.streams.model.IntervalPair;
import br.ufes.moviemonitor.streams.model.TrendState;
import br.ufes.moviemonitor.streams.model.WindowSummary;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;

/**
 * Topologia única do Movie Event Monitor 2.0, com três ramificações sobre o mesmo stream validado:
 *
 *   1. S01 MOVIE_TRENDING             — comparação consecutiva (Aggregate sem janela).
 *   2. S02 POPULARITY_SURGE e
 *      S05 MOVIE_RECEPTION_DIVERGENCE — uma agregação Hopping (24h, avanço 6h) compartilhada;
 *                                        S05 = Inner Join (24h) + Allen Overlaps.
 *   3. S03 MOVIE_RESURGENCE           — agregação Tumbling (24h) + Inner Join (7 dias) + Allen Before.
 *
 * Toda a lógica de detecção está aqui; o dashboard apenas apresenta os resultados.
 */
public final class MovieStreamsTopology {
    static final Duration WINDOW_SIZE = Duration.ofHours(24);
    static final Duration HOPPING_ADVANCE = Duration.ofHours(6);
    static final Duration WINDOW_GRACE = Duration.ofHours(1);
    static final Duration WINDOW_RETENTION = Duration.ofHours(48);
    static final Duration S05_JOIN_HORIZON = Duration.ofHours(24);
    static final Duration S03_JOIN_HORIZON = Duration.ofDays(7);
    static final Duration JOIN_GRACE = Duration.ofHours(26);

    private static final Serde<String> KEY = Serdes.String();
    private static final Serde<MovieEvent> MOVIE = new JsonSerde<>(MovieEvent.class).serde();
    private static final Serde<MovieAlertEvent> ALERT = new JsonSerde<>(MovieAlertEvent.class).serde();
    private static final Serde<TrendState> TREND_STATE = new JsonSerde<>(TrendState.class).serde();
    private static final Serde<WindowSummary> SUMMARY = new JsonSerde<>(WindowSummary.class).serde();

    private MovieStreamsTopology() {}

    public static Topology build() { return build(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC, Config.SOURCE); }

    public static Topology build(String inputTopic, String outputTopic, String expectedSource) {
        StreamsBuilder builder = new StreamsBuilder();

        // Entrada comum: chave = movieId; observações inválidas são descartadas (stateless).
        KStream<String, MovieEvent> observations = builder
                .stream(inputTopic, Consumed.with(KEY, MOVIE).withName("read-observations"))
                .filter((movieId, movie) -> ObservationValidator.accept(movieId, movie, expectedSource),
                        Named.as("validate-observation"));

        addTrending(observations, outputTopic);

        KStream<String, WindowSummary> hopping = summarize(observations, "hopping",
                TimeWindows.ofSizeAndGrace(WINDOW_SIZE, WINDOW_GRACE).advanceBy(HOPPING_ADVANCE));
        addPopularitySurgeAndReceptionDivergence(hopping, outputTopic);

        KStream<String, WindowSummary> tumbling = summarize(observations, "tumbling",
                TimeWindows.ofSizeAndGrace(WINDOW_SIZE, WINDOW_GRACE));
        addResurgence(tumbling, outputTopic);

        return builder.build();
    }

    /** S01: Aggregate guarda a observação anterior por filme; toStream propaga cada transição. */
    private static void addTrending(KStream<String, MovieEvent> observations, String outputTopic) {
        observations
                .groupByKey(Grouped.with("s01-group-by-movie", KEY, MOVIE))
                .aggregate(TrendState::empty, (movieId, observation, state) -> state.next(observation),
                        Named.as("s01-compare-with-previous"),
                        Materialized.<String, TrendState, KeyValueStore<Bytes, byte[]>>as("s01-previous-observation-store")
                                .withKeySerde(KEY).withValueSerde(TREND_STATE).withCachingDisabled())
                .toStream(Named.as("s01-transitions"))
                .filter((movieId, state) -> state.confirmed(), Named.as("s01-filter-confirmed"))
                .mapValues(CepEvents::trending, Named.as("s01-build-event"))
                .peek(MovieStreamsTopology::log, Named.as("s01-log"))
                .to(outputTopic, Produced.with(KEY, ALERT).withName("s01-write"));
    }

    /**
     * Agregação por janela, comum às ramificações Hopping e Tumbling. Suppress libera somente o resultado
     * final de cada janela (quando o stream-time passa de fim + grace). Depois, as fronteiras da janela são
     * copiadas para o valor e a chave volta a ser apenas o movieId, como o Join exige.
     */
    private static KStream<String, WindowSummary> summarize(KStream<String, MovieEvent> observations, String name,
                                                            TimeWindows windows) {
        return observations
                .groupByKey(Grouped.with(name + "-group-by-movie", KEY, MOVIE))
                .windowedBy(windows)
                .aggregate(WindowSummary::empty, (movieId, observation, summary) -> summary.add(observation),
                        Named.as(name + "-aggregate"),
                        Materialized.<String, WindowSummary, WindowStore<Bytes, byte[]>>as(name + "-summary-store")
                                .withKeySerde(KEY).withValueSerde(SUMMARY)
                                .withRetention(WINDOW_RETENTION).withCachingDisabled())
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName(name + "-final-result"))
                .toStream(Named.as(name + "-closed-windows"))
                .mapValues((window, summary) -> summary.withWindow(window.window().startTime(), window.window().endTime()),
                        Named.as(name + "-attach-window-bounds"))
                .selectKey((window, summary) -> window.key(), Named.as(name + "-key-by-movie"));
    }

    /** S02 sobre as janelas Hopping fechadas; S05 = S02 (A) ⋈ queda de avaliação (B) + Allen Overlaps. */
    private static void addPopularitySurgeAndReceptionDivergence(KStream<String, WindowSummary> hopping, String outputTopic) {
        KStream<String, WindowSummary> surges = hopping
                .filter((movieId, summary) -> CepRules.isPopularitySurge(summary), Named.as("s02-filter-popularity-surge"));

        surges.mapValues(CepEvents::popularitySurge, Named.as("s02-build-event"))
                .peek(MovieStreamsTopology::log, Named.as("s02-log"))
                .to(outputTopic, Produced.with(KEY, ALERT).withName("s02-write"));

        KStream<String, WindowSummary> ratingDeclines = hopping
                .filter((movieId, summary) -> CepRules.isRatingDecline(summary), Named.as("s05-filter-rating-decline"));

        surges.join(ratingDeclines, IntervalPair::new,
                        JoinWindows.ofTimeDifferenceAndGrace(S05_JOIN_HORIZON, JOIN_GRACE),
                        StreamJoined.with(KEY, SUMMARY, SUMMARY).withName("s05-join").withStoreName("s05-join-store"))
                .filter((movieId, pair) -> CepRules.isReceptionDivergence(pair.first(), pair.second()),
                        Named.as("s05-filter-allen-overlaps"))
                .mapValues(CepEvents::receptionDivergence, Named.as("s05-build-event"))
                .peek(MovieStreamsTopology::log, Named.as("s05-log"))
                .to(outputTopic, Produced.with(KEY, ALERT).withName("s05-write"));
    }

    /** S03: queda (A) ⋈ crescimento (B) do mesmo filme em até 7 dias + Allen Before e recuperação. */
    private static void addResurgence(KStream<String, WindowSummary> tumbling, String outputTopic) {
        KStream<String, WindowSummary> declines = tumbling
                .filter((movieId, summary) -> CepRules.isPopularityDecline(summary), Named.as("s03-filter-popularity-decline"));
        KStream<String, WindowSummary> growths = tumbling
                .filter((movieId, summary) -> CepRules.isPopularityGrowth(summary), Named.as("s03-filter-popularity-growth"));

        declines.join(growths, IntervalPair::new,
                        JoinWindows.ofTimeDifferenceAndGrace(S03_JOIN_HORIZON, JOIN_GRACE),
                        StreamJoined.with(KEY, SUMMARY, SUMMARY).withName("s03-join").withStoreName("s03-join-store"))
                .filter((movieId, pair) -> CepRules.isResurgence(pair.first(), pair.second()),
                        Named.as("s03-filter-allen-before-and-recovery"))
                .mapValues(CepEvents::resurgence, Named.as("s03-build-event"))
                .peek(MovieStreamsTopology::log, Named.as("s03-log"))
                .to(outputTopic, Produced.with(KEY, ALERT).withName("s03-write"));
    }

    private static void log(String movieId, MovieAlertEvent event) {
        System.out.println("Detected " + event.eventType() + " movie=" + movieId + " \"" + event.title()
                + "\" at " + event.timestamp() + " id=" + event.eventId());
    }
}
