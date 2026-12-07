package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.streams.model.WindowSummary;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Regras puras: limites exatos (inclusivos), base zero, suficiência e Allen dentro de S03/S05. */
class CepRulesTest {
    private static final Instant BASE = Instant.parse("2026-01-05T00:00:00Z");

    private static MovieEvent obs(double hours, double popularity, double rating, int votes) {
        return MovieEvent.observation("SIMULATION", 1, "Film", "2025-01-01", rating, votes, popularity,
                BASE.plus(Duration.ofMinutes((long) (hours * 60))), List.of());
    }

    /** Janela com 13 observações de h0 a h0+6h, interpolando os valores entre o início e o fim. */
    private static WindowSummary window(double h0, double p0, double p1, double r0, double r1, int v0, int v1) {
        WindowSummary summary = WindowSummary.empty();
        for (int i = 0; i <= 12; i++) {
            double f = i / 12.0;
            summary = summary.add(obs(h0 + i * 0.5, i == 12 ? p1 : p0 + (p1 - p0) * f, i == 12 ? r1 : r0 + (r1 - r0) * f,
                    i == 12 ? v1 : (int) Math.round(v0 + (v1 - v0) * f)));
        }
        return summary.withWindow(BASE, BASE.plus(Duration.ofHours(24)));
    }

    private static WindowSummary popularity(double h0, double p0, double p1) { return window(h0, p0, p1, 7, 7, 100, 100); }

    // ---------- S01 ----------

    @Test void s01UsesExactDecimalsAtTheLimits() {
        // Em double, 8.2 - 7.7 < 0.5; em BigDecimal é exatamente 0.5 e o limite é inclusivo.
        assertEquals(List.of("popularity", "voteCount", "rating"), CepRules.trendingIndicators(obs(0, 20, 7.7, 100), obs(1, 25, 8.2, 200)));
        assertTrue(CepRules.isTrending(obs(0, 20, 7.7, 100), obs(1, 25, 7.7, 200)));
        assertFalse(CepRules.isTrending(obs(0, 20, 7.0, 100), obs(1, 20, 7.5, 100)), "só um critério");
        assertFalse(CepRules.isTrending(obs(0, 20, 7.0, 100), obs(1, 24.99, 7.49, 199)), "abaixo dos três limites");
    }

    // ---------- suficiência ----------

    @Test void windowRulesRequireTwelveDistinctObservationsAndSixHours() {
        assertTrue(CepRules.hasEnoughData(popularity(0, 40, 85)));
        WindowSummary eleven = WindowSummary.empty();
        for (int i = 0; i < 11; i++) eleven = eleven.add(obs(i * 0.6, 40 + i * 5, 7, 100));
        assertEquals(11, eleven.observationCount());
        assertFalse(CepRules.hasEnoughData(eleven), "11 observações não bastam");
        WindowSummary shortCoverage = WindowSummary.empty();
        for (int i = 0; i < 12; i++) shortCoverage = shortCoverage.add(obs(i * 0.5, 40 + i * 5, 7, 100));
        assertEquals(Duration.ofMinutes(330), shortCoverage.coverage());
        assertFalse(CepRules.hasEnoughData(shortCoverage), "5h30 de cobertura não bastam");
    }

    @Test void duplicatesAndLateObservationsUseEventTimeExtremes() {
        WindowSummary summary = WindowSummary.empty().add(obs(2, 50, 7, 100)).add(obs(1, 45, 7, 100))
                .add(obs(2, 99, 7, 100)).add(obs(3, 60, 7, 100));
        assertEquals(3, summary.observationCount(), "o mesmo instante não conta duas vezes");
        assertEquals(45, summary.first().popularity(), "primeira por event-time, não por chegada");
        assertEquals(60, summary.last().popularity());
    }

    // ---------- S02 ----------

    @Test void s02HybridRuleAtExactLimits() {
        assertTrue(CepRules.isPopularitySurge(popularity(0, 40, 60)), "+20 e +50% exatos, final 60");
        assertFalse(CepRules.isPopularitySurge(popularity(0, 40, 59.99)));
        assertFalse(CepRules.isPopularitySurge(popularity(0, 100, 130)), "+30 mas só +30%");
        assertFalse(CepRules.isPopularitySurge(popularity(0, 19, 39)), "final abaixo de 40");
        assertFalse(CepRules.isPopularitySurge(popularity(0, 0, 50)), "base zero é indeterminada");
        assertTrue(CepRules.isPopularitySurge(popularity(0, 40, 85)), "exemplo do documento 02");
    }

    // ---------- S05 ----------

    @Test void s05RatingDeclineNeedsHalfPointAndHundredVotes() {
        assertTrue(CepRules.isRatingDecline(window(0, 40, 40, 8.1, 7.6, 1000, 1100)));
        assertFalse(CepRules.isRatingDecline(window(0, 40, 40, 8.1, 7.61, 1000, 1250)), "queda de 0,49");
        assertFalse(CepRules.isRatingDecline(window(0, 40, 40, 8.1, 7.0, 1000, 1099)), "só 99 votos");
    }

    @Test void s05RequiresStrictOverlapsOfObservedIntervals() {
        WindowSummary surge = window(0, 40, 85, 8, 8, 100, 100);           // observado 00:00–06:00
        assertTrue(CepRules.isReceptionDivergence(surge, window(3, 40, 40, 8.1, 7, 1000, 1250)));
        assertFalse(CepRules.isReceptionDivergence(surge, window(0, 40, 40, 8.1, 7, 1000, 1250)), "Equals");
        assertFalse(CepRules.isReceptionDivergence(surge, window(6, 40, 40, 8.1, 7, 1000, 1250)), "Meets");
        assertFalse(CepRules.isReceptionDivergence(surge, window(-3, 40, 40, 8.1, 7, 1000, 1250)), "Overlapped-by");
        assertFalse(CepRules.isReceptionDivergence(surge, window(9, 40, 40, 8.1, 7, 1000, 1250)), "Before");
    }

    // ---------- S03 ----------

    @Test void s03DeclineAndGrowthClassification() {
        assertTrue(CepRules.isPopularityDecline(popularity(0, 100, 40)));
        assertTrue(CepRules.isPopularityDecline(popularity(0, 100, 70)), "-30 e -30% exatos");
        assertFalse(CepRules.isPopularityDecline(popularity(0, 100, 70.01)));
        assertTrue(CepRules.isPopularityGrowth(popularity(0, 41, 85)));
        assertFalse(CepRules.isPopularityGrowth(popularity(0, 100, 125)), "+25 mas só +25%");
    }

    @Test void s03ResurgenceNeedsBeforeHorizonAndRecovery() {
        WindowSummary decline = popularity(24, 100, 40);                         // dia 1, perda 60
        assertTrue(CepRules.isResurgence(decline, popularity(96, 41, 85)), "recuperação 75%");
        assertTrue(CepRules.isResurgence(decline, popularity(96, 41, 70)), "recuperação exata de 50%");
        assertFalse(CepRules.isResurgence(decline, popularity(96, 41, 62)), "recuperação 36,7%");
        assertFalse(CepRules.isResurgence(decline, popularity(30, 41, 85)), "Meets: B começa quando A termina");
        assertFalse(CepRules.isResurgence(popularity(96, 100, 40), popularity(24, 41, 85)), "crescimento antes da queda");
        assertTrue(CepRules.isResurgence(decline, popularity(24 + 168, 41, 85)), "fins a exatamente 7 dias");
        assertFalse(CepRules.isResurgence(decline, popularity(24 + 168.5, 41, 85)), "além de 7 dias");
    }
}
