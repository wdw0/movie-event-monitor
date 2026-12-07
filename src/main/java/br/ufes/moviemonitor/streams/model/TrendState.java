package br.ufes.moviemonitor.streams.model;

import br.ufes.moviemonitor.model.MovieEvent;
import br.ufes.moviemonitor.streams.CepRules;

/**
 * Estado da S01 por filme, guardado no State Store "s01-previous-observation-store".
 *
 * current  = última observação aceita (base da próxima comparação).
 * previous = observação com a qual current foi comparada; nula quando a última entrada foi a primeira
 *            observação do filme ou foi rejeitada.
 * confirmed = resultado explícito da transição atual. Uma rejeição sempre o zera, para que o
 *            resultado positivo anterior nunca seja reemitido.
 */
public record TrendState(MovieEvent previous, MovieEvent current, boolean confirmed) {
    public static TrendState empty() { return new TrendState(null, null, false); }

    public TrendState next(MovieEvent observation) {
        if (current == null) return new TrendState(null, observation, false);
        // Duplicada ou fora de ordem: mantém a base anterior e não confirma nada.
        if (!observation.timestamp().isAfter(current.timestamp())) return new TrendState(null, current, false);
        return new TrendState(current, observation, CepRules.isTrending(current, observation));
    }
}
