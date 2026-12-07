package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.streams.model.IntervalPair;
import br.ufes.moviemonitor.streams.model.TrendState;
import br.ufes.moviemonitor.streams.model.WindowSummary;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import static br.ufes.moviemonitor.streams.CepRules.dec;

/**
 * Monta os eventos compostos (etapa MapValues das topologias) com as evidências de cada detecção.
 *
 * O eventId é determinístico (tipo, fonte, filme e identidade da observação, janela ou par), para que
 * a repetição física de um mesmo resultado, possível em at-least-once, seja reconhecida pelo dashboard.
 */
public final class CepEvents {
    private CepEvents() {}

    public static final String TRENDING = "MOVIE_TRENDING";
    public static final String POPULARITY_SURGE = "POPULARITY_SURGE";
    public static final String RESURGENCE = "MOVIE_RESURGENCE";
    public static final String RECEPTION_DIVERGENCE = "MOVIE_RECEPTION_DIVERGENCE";

    public static MovieAlertEvent trending(TrendState state) {
        MovieEvent previous = state.previous(), current = state.current();
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("previousObservedAt", previous.timestamp());
        details.put("observedAt", current.timestamp());
        details.put("previousPopularity", previous.popularity());
        details.put("currentPopularity", current.popularity());
        details.put("previousVoteCount", previous.voteCount());
        details.put("currentVoteCount", current.voteCount());
        details.put("previousRating", previous.rating());
        details.put("currentRating", current.rating());
        details.put("matchedIndicators", CepRules.trendingIndicators(previous, current));
        details.put("thresholds", CepRules.thresholds("trendPopularityIncrease", "trendVoteIncrease", "trendRatingIncrease"));
        String id = String.join(":", TRENDING, current.source(), Integer.toString(current.movieId()),
                Long.toString(current.timestamp().toEpochMilli()));
        return event(TRENDING, current.movieId(), current.title(), current.source(), current.timestamp(), details, id);
    }

    public static MovieAlertEvent popularitySurge(WindowSummary s) {
        BigDecimal initial = dec(s.first().popularity()), last = dec(s.last().popularity());
        BigDecimal growth = last.subtract(initial);
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("windowStart", s.windowStart());
        details.put("windowEnd", s.windowEnd());
        details.put("firstObservedAt", s.first().at());
        details.put("lastObservedAt", s.last().at());
        details.put("initialPopularity", s.first().popularity());
        details.put("finalPopularity", s.last().popularity());
        details.put("absoluteGrowth", growth);
        details.put("percentageGrowth", CepRules.percent(growth, initial));
        details.put("observationCount", s.observationCount());
        details.put("thresholds", CepRules.thresholds("surgeMinGrowth", "surgeMinPercent", "surgeMinFinalPopularity",
                "minObservations", "minCoverageHours"));
        String id = String.join(":", POPULARITY_SURGE, s.source(), Integer.toString(s.movieId()),
                Long.toString(s.windowStart().toEpochMilli()));
        return event(POPULARITY_SURGE, s.movieId(), s.title(), s.source(), s.last().at(), details, id);
    }

    /** S03: first = queda (A), second = crescimento (B). */
    public static MovieAlertEvent resurgence(IntervalPair pair) {
        WindowSummary decline = pair.first(), growth = pair.second();
        BigDecimal loss = dec(decline.first().popularity()).subtract(dec(decline.last().popularity()));
        BigDecimal recovered = dec(growth.last().popularity()).subtract(dec(decline.last().popularity()));
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("temporalRelation", "BEFORE");
        details.put("popularityDecline", interval(decline));
        details.put("popularityGrowth", interval(growth));
        details.put("popularityLoss", loss);
        details.put("recoveryPercentage", CepRules.percent(recovered, loss));
        details.put("thresholds", CepRules.thresholds("resurgenceMinDrop", "resurgenceMinDropPercent", "resurgenceMinGrowth",
                "resurgenceMinGrowthPercent", "resurgenceMinRecoveryPercent", "resurgenceMinFinalPopularity",
                "resurgenceHorizonDays", "minObservations", "minCoverageHours"));
        return pairEvent(RESURGENCE, decline, growth, details);
    }

    /** S05: first = crescimento de popularidade (A), second = queda da avaliação (B). */
    public static MovieAlertEvent receptionDivergence(IntervalPair pair) {
        WindowSummary surge = pair.first(), decline = pair.second();
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("temporalRelation", "OVERLAPS");
        details.put("popularitySurge", interval(surge));
        details.put("ratingDecline", interval(decline));
        details.put("overlapStart", decline.first().at());
        details.put("overlapEnd", surge.last().at());
        details.put("thresholds", CepRules.thresholds("surgeMinGrowth", "surgeMinPercent", "surgeMinFinalPopularity",
                "divergenceMinRatingDrop", "divergenceMinVoteIncrease", "minObservations", "minCoverageHours"));
        return pairEvent(RECEPTION_DIVERGENCE, surge, decline, details);
    }

    private static MovieAlertEvent pairEvent(String type, WindowSummary a, WindowSummary b, Map<String, Object> details) {
        String id = String.join(":", type, a.source(), Integer.toString(a.movieId()),
                Long.toString(a.windowStart().toEpochMilli()), Long.toString(b.windowStart().toEpochMilli()));
        Instant businessTime = a.last().at().isAfter(b.last().at()) ? a.last().at() : b.last().at();
        return event(type, a.movieId(), b.title(), a.source(), businessTime, details, id);
    }

    private static Map<String, Object> interval(WindowSummary s) {
        Map<String, Object> interval = new LinkedHashMap<>();
        interval.put("windowStart", s.windowStart());
        interval.put("windowEnd", s.windowEnd());
        interval.put("firstObservedAt", s.first().at());
        interval.put("lastObservedAt", s.last().at());
        interval.put("initialPopularity", s.first().popularity());
        interval.put("finalPopularity", s.last().popularity());
        interval.put("initialRating", s.first().rating());
        interval.put("finalRating", s.last().rating());
        interval.put("initialVoteCount", s.first().voteCount());
        interval.put("finalVoteCount", s.last().voteCount());
        interval.put("observationCount", s.observationCount());
        return interval;
    }

    private static MovieAlertEvent event(String type, int movieId, String title, String source, Instant timestamp,
                                         Map<String, Object> details, String id) {
        return new MovieAlertEvent(type, movieId, title, timestamp, details, id, MovieAlertEvent.SCHEMA_VERSION,
                source, Instant.now());
    }
}
