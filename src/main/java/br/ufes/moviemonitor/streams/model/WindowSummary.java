package br.ufes.moviemonitor.streams.model;

import br.ufes.moviemonitor.model.MovieEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Resultado da agregação de uma janela (Hopping ou Tumbling) para um filme.
 *
 * Guarda a primeira e a última observação segundo o event-time (não a ordem de chegada) e o conjunto
 * de instantes distintos já vistos, que serve de deduplicação: uma observação repetida para o mesmo
 * instante não conta de novo. windowStart/windowEnd são as fronteiras nominais da janela, preenchidas
 * depois do Suppress; os limites usados na álgebra de Allen são first.at e last.at.
 */
public record WindowSummary(int movieId, String title, String source, Point first, Point last,
                            List<Long> observedAt, Instant windowStart, Instant windowEnd) {

    /** Valores de uma observação usados pelas regras. */
    public record Point(Instant at, double popularity, double rating, int voteCount) {}

    public static WindowSummary empty() {
        return new WindowSummary(0, null, null, null, null, List.of(), null, null);
    }

    public WindowSummary add(MovieEvent event) {
        long millis = event.timestamp().toEpochMilli();
        int position = Collections.binarySearch(observedAt, millis);
        if (position >= 0) return this;
        List<Long> instants = new ArrayList<>(observedAt);
        instants.add(-position - 1, millis);
        Point point = new Point(event.timestamp(), event.popularity(), event.rating(), event.voteCount());
        Point newFirst = first == null || event.timestamp().isBefore(first.at()) ? point : first;
        Point newLast = last == null || event.timestamp().isAfter(last.at()) ? point : last;
        return new WindowSummary(event.movieId(), event.title(), event.source(), newFirst, newLast,
                List.copyOf(instants), windowStart, windowEnd);
    }

    public WindowSummary withWindow(Instant start, Instant end) {
        return new WindowSummary(movieId, title, source, first, last, observedAt, start, end);
    }

    public int observationCount() { return observedAt.size(); }

    public Duration coverage() { return Duration.between(first.at(), last.at()); }

    /** Intervalo de comportamento: da primeira à última observação válida da janela. */
    public MovieInterval observedInterval() { return new MovieInterval(movieId, title, first.at(), last.at()); }
}
