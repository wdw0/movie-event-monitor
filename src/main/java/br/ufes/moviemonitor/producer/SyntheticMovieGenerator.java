package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.model.MovieEvent;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Cenários determinísticos do ambiente simulado. Gera apenas observações primitivas (MOVIE_UPDATE);
 * os eventos compostos precisam sair das topologias Kafka Streams.
 *
 * O event-time começa em START (segunda-feira, 00:00 UTC) e avança em passos de 30 minutos, independente
 * do relógio real. "h" abaixo é o número de horas desde START. Todos os filmes continuam publicando até
 * o último passo (dia 5, 02:00), o que avança o stream-time de cada partição além de fim da janela + grace.
 *
 *   900001 S01: estável; em h=10 salta P 20→25, V 100→200, R 7,7→8,2 (limites exatos, três critérios).
 *   900002 S02: P sobe linearmente 40→85 no dia 1.
 *   900003 S05: P 40→85 no dia 1 (A); R 8,1→7,0 e V 1000→1250 de h=36 a h=59,5 (B).
 *   900004 S03: P 100→40 no dia 1 (queda); estável nos dias 2 e 3; P 41→85 no dia 4 (crescimento).
 *   900005 neutro: P, R e V constantes; não deve gerar evento composto.
 */
public final class SyntheticMovieGenerator {
    public static final Instant START = Instant.parse("2026-01-05T00:00:00Z");
    public static final Duration STEP = Duration.ofMinutes(30);
    /** Passos 0..244: de START até o dia 5 às 02:00. */
    public static final int STEPS = 245;

    private static final List<Scenario> SCENARIOS = List.of(
            new Scenario(900001, "[SIM] Estrela em Ascensão (S01)", "2025-11-01"),
            new Scenario(900002, "[SIM] Onda de Popularidade (S02)", "2025-10-10"),
            new Scenario(900003, "[SIM] Recepção Dividida (S05)", "2025-09-19"),
            new Scenario(900004, "[SIM] A Volta por Cima (S03)", "2025-08-15"),
            new Scenario(900005, "[SIM] Filme Neutro (controle)", "2025-07-04"));

    /** Observações de um passo, uma por filme, todas com o mesmo instante observado. */
    public List<MovieEvent> batch(int step) {
        Instant at = START.plus(STEP.multipliedBy(step));
        double h = step / 2.0;
        return SCENARIOS.stream().map(s -> s.observe(h, at)).toList();
    }

    /** Todos os passos em ordem cronológica global. */
    public List<MovieEvent> all() {
        List<MovieEvent> events = new ArrayList<>();
        for (int step = 0; step < STEPS; step++) events.addAll(batch(step));
        return events;
    }

    public int movieCount() { return SCENARIOS.size(); }

    private record Scenario(int id, String title, String releaseDate) {
        MovieEvent observe(double h, Instant at) {
            double popularity, rating, votes;
            switch (id) {
                case 900001 -> { popularity = h < 10 ? 20 : 25; rating = h < 10 ? 7.7 : 8.2; votes = h < 10 ? 100 : 200; }
                case 900002 -> { popularity = linear(h, 24, 47.5, 40, 85); rating = 7.2; votes = 800; }
                case 900003 -> {
                    popularity = linear(h, 24, 47.5, 40, 85);
                    rating = linear(h, 36, 59.5, 8.1, 7.0);
                    votes = linear(h, 36, 59.5, 1000, 1250);
                }
                case 900004 -> { popularity = h < 96 ? linear(h, 24, 47.5, 100, 40) : linear(h, 96, 119.5, 41, 85); rating = 7.5; votes = 2000; }
                default -> { popularity = 30; rating = 7.0; votes = 500; }
            }
            return MovieEvent.observation("SIMULATION", id, title, releaseDate, round2(rating), (int) Math.round(votes),
                    round2(popularity), at, List.of("Simulation"));
        }
    }

    /** Interpolação usada só na geração sintética; o processamento nunca interpola. */
    private static double linear(double h, double h0, double h1, double v0, double v1) {
        if (h <= h0) return v0;
        if (h >= h1) return v1;
        return v0 + (v1 - v0) * (h - h0) / (h1 - h0);
    }

    private static double round2(double value) {
        return new BigDecimal(Double.toString(value)).setScale(2, RoundingMode.HALF_UP).doubleValue();
    }
}
