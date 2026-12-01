package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.streams.model.WindowSummary;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Regras de negócio das quatro situações, como funções puras (sem Kafka), testáveis isoladamente.
 *
 * Todas as comparações usam BigDecimal construído da representação decimal do valor
 * (BigDecimal.valueOf), de modo que 7,7 → 8,2 é exatamente +0,5. Limiares são inclusivos.
 * Percentuais são comparados sem divisão: 100 × Δ ≥ p × base. Base zero nunca confirma regra percentual.
 */
public final class CepRules {
    private CepRules() {}

    // S01 — MOVIE_TRENDING (variáveis do Projeto 1)
    public static final BigDecimal TREND_POPULARITY_INCREASE = Config.threshold("TREND_POPULARITY_INCREASE", "5");
    public static final BigDecimal TREND_VOTE_INCREASE = Config.threshold("TREND_VOTE_INCREASE", "100");
    public static final BigDecimal TREND_RATING_INCREASE = Config.threshold("TREND_RATING_INCREASE", "0.5");

    // Suficiência comum às regras com janela
    public static final int MIN_OBSERVATIONS = 12;
    public static final Duration MIN_COVERAGE = Duration.ofHours(6);

    // S02 — POPULARITY_SURGE (também é o lado A da S05)
    public static final BigDecimal SURGE_MIN_GROWTH = Config.threshold("SURGE_MIN_GROWTH", "20");
    public static final BigDecimal SURGE_MIN_PERCENT = Config.threshold("SURGE_MIN_PERCENT", "50");
    public static final BigDecimal SURGE_MIN_FINAL_POPULARITY = Config.threshold("SURGE_MIN_FINAL_POPULARITY", "40");

    // S03 — MOVIE_RESURGENCE
    public static final BigDecimal RESURGENCE_MIN_DROP = Config.threshold("RESURGENCE_MIN_DROP", "20");
    public static final BigDecimal RESURGENCE_MIN_DROP_PERCENT = Config.threshold("RESURGENCE_MIN_DROP_PERCENT", "30");
    public static final BigDecimal RESURGENCE_MIN_GROWTH = Config.threshold("RESURGENCE_MIN_GROWTH", "20");
    public static final BigDecimal RESURGENCE_MIN_GROWTH_PERCENT = Config.threshold("RESURGENCE_MIN_GROWTH_PERCENT", "30");
    public static final BigDecimal RESURGENCE_MIN_RECOVERY_PERCENT = Config.threshold("RESURGENCE_MIN_RECOVERY_PERCENT", "50");
    public static final BigDecimal RESURGENCE_MIN_FINAL_POPULARITY = Config.threshold("RESURGENCE_MIN_FINAL_POPULARITY", "40");
    public static final Duration RESURGENCE_HORIZON = Duration.ofDays(7);

    // S05 — MOVIE_RECEPTION_DIVERGENCE (lado B: queda da avaliação)
    public static final BigDecimal DIVERGENCE_MIN_RATING_DROP = Config.threshold("DIVERGENCE_MIN_RATING_DROP", "0.5");
    public static final BigDecimal DIVERGENCE_MIN_VOTE_INCREASE = Config.threshold("DIVERGENCE_MIN_VOTE_INCREASE", "100");

    private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);

    public static BigDecimal dec(double value) { return BigDecimal.valueOf(value); }
    public static BigDecimal dec(int value) { return BigDecimal.valueOf(value); }

    // ---------- S01 ----------

    /** Indicadores que cresceram pelo menos o limiar entre duas observações consecutivas. */
    public static List<String> trendingIndicators(MovieEvent previous, MovieEvent current) {
        List<String> matched = new ArrayList<>();
        if (dec(current.popularity()).subtract(dec(previous.popularity())).compareTo(TREND_POPULARITY_INCREASE) >= 0) matched.add("popularity");
        if (dec(current.voteCount()).subtract(dec(previous.voteCount())).compareTo(TREND_VOTE_INCREASE) >= 0) matched.add("voteCount");
        if (dec(current.rating()).subtract(dec(previous.rating())).compareTo(TREND_RATING_INCREASE) >= 0) matched.add("rating");
        return matched;
    }

    /** Regra original do Projeto 1: pelo menos dois dos três indicadores cresceram. */
    public static boolean isTrending(MovieEvent previous, MovieEvent current) {
        return trendingIndicators(previous, current).size() >= 2;
    }

    // ---------- suficiência e variações ----------

    /** Pelo menos 12 observações distintas e 6 horas entre a primeira e a última. */
    public static boolean hasEnoughData(WindowSummary s) {
        return s.first() != null && s.observationCount() >= MIN_OBSERVATIONS && s.coverage().compareTo(MIN_COVERAGE) >= 0;
    }

    static boolean grewAtLeast(BigDecimal initial, BigDecimal last, BigDecimal absolute, BigDecimal percent) {
        BigDecimal growth = last.subtract(initial);
        return initial.signum() > 0 && growth.compareTo(absolute) >= 0
                && growth.multiply(HUNDRED).compareTo(percent.multiply(initial)) >= 0;
    }

    static boolean droppedAtLeast(BigDecimal initial, BigDecimal last, BigDecimal absolute, BigDecimal percent) {
        BigDecimal drop = initial.subtract(last);
        return initial.signum() > 0 && drop.compareTo(absolute) >= 0
                && drop.multiply(HUNDRED).compareTo(percent.multiply(initial)) >= 0;
    }

    // ---------- S02 / lado A da S05 ----------

    public static boolean isPopularitySurge(WindowSummary s) {
        if (!hasEnoughData(s)) return false;
        BigDecimal initial = dec(s.first().popularity()), last = dec(s.last().popularity());
        return grewAtLeast(initial, last, SURGE_MIN_GROWTH, SURGE_MIN_PERCENT)
                && last.compareTo(SURGE_MIN_FINAL_POPULARITY) >= 0;
    }

    // ---------- lado B da S05 ----------

    public static boolean isRatingDecline(WindowSummary s) {
        if (!hasEnoughData(s)) return false;
        BigDecimal ratingDrop = dec(s.first().rating()).subtract(dec(s.last().rating()));
        BigDecimal voteIncrease = dec(s.last().voteCount()).subtract(dec(s.first().voteCount()));
        return ratingDrop.compareTo(DIVERGENCE_MIN_RATING_DROP) >= 0 && voteIncrease.compareTo(DIVERGENCE_MIN_VOTE_INCREASE) >= 0;
    }

    /** S05: crescimento A e queda de avaliação B na relação de Allen Overlaps (estrita). */
    public static boolean isReceptionDivergence(WindowSummary surge, WindowSummary ratingDecline) {
        return AllenIntervalAlgebra.overlaps(surge.observedInterval(), ratingDecline.observedInterval());
    }

    // ---------- S03 ----------

    public static boolean isPopularityDecline(WindowSummary s) {
        return hasEnoughData(s) && droppedAtLeast(dec(s.first().popularity()), dec(s.last().popularity()),
                RESURGENCE_MIN_DROP, RESURGENCE_MIN_DROP_PERCENT);
    }

    public static boolean isPopularityGrowth(WindowSummary s) {
        return hasEnoughData(s) && grewAtLeast(dec(s.first().popularity()), dec(s.last().popularity()),
                RESURGENCE_MIN_GROWTH, RESURGENCE_MIN_GROWTH_PERCENT);
    }

    /** S03: queda A before crescimento B, B em até 7 dias, B final ≥ 40 e recuperação ≥ 50% da perda. */
    public static boolean isResurgence(WindowSummary decline, WindowSummary growth) {
        BigDecimal loss = dec(decline.first().popularity()).subtract(dec(decline.last().popularity()));
        BigDecimal recovered = dec(growth.last().popularity()).subtract(dec(decline.last().popularity()));
        return AllenIntervalAlgebra.before(decline.observedInterval(), growth.observedInterval())
                && Duration.between(decline.last().at(), growth.last().at()).compareTo(RESURGENCE_HORIZON) <= 0
                && dec(growth.last().popularity()).compareTo(RESURGENCE_MIN_FINAL_POPULARITY) >= 0
                && recovered.multiply(HUNDRED).compareTo(RESURGENCE_MIN_RECOVERY_PERCENT.multiply(loss)) >= 0;
    }

    /** Percentual apenas para exibição (2 casas); as regras não dependem deste arredondamento. */
    public static BigDecimal percent(BigDecimal part, BigDecimal base) {
        return part.multiply(HUNDRED).divide(base, 2, RoundingMode.HALF_UP);
    }

    public static Map<String, Object> thresholds(String... names) {
        Map<String, Object> all = new LinkedHashMap<>();
        all.put("trendPopularityIncrease", TREND_POPULARITY_INCREASE);
        all.put("trendVoteIncrease", TREND_VOTE_INCREASE);
        all.put("trendRatingIncrease", TREND_RATING_INCREASE);
        all.put("minObservations", MIN_OBSERVATIONS);
        all.put("minCoverageHours", MIN_COVERAGE.toHours());
        all.put("surgeMinGrowth", SURGE_MIN_GROWTH);
        all.put("surgeMinPercent", SURGE_MIN_PERCENT);
        all.put("surgeMinFinalPopularity", SURGE_MIN_FINAL_POPULARITY);
        all.put("resurgenceMinDrop", RESURGENCE_MIN_DROP);
        all.put("resurgenceMinDropPercent", RESURGENCE_MIN_DROP_PERCENT);
        all.put("resurgenceMinGrowth", RESURGENCE_MIN_GROWTH);
        all.put("resurgenceMinGrowthPercent", RESURGENCE_MIN_GROWTH_PERCENT);
        all.put("resurgenceMinRecoveryPercent", RESURGENCE_MIN_RECOVERY_PERCENT);
        all.put("resurgenceMinFinalPopularity", RESURGENCE_MIN_FINAL_POPULARITY);
        all.put("resurgenceHorizonDays", RESURGENCE_HORIZON.toDays());
        all.put("divergenceMinRatingDrop", DIVERGENCE_MIN_RATING_DROP);
        all.put("divergenceMinVoteIncrease", DIVERGENCE_MIN_VOTE_INCREASE);
        Map<String, Object> selected = new LinkedHashMap<>();
        for (String name : names) selected.put(name, all.get(name));
        return selected;
    }
}
