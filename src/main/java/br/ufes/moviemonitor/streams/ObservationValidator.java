package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.model.MovieEvent;

/**
 * Validação das observações primitivas (etapa Filter de entrada). Registros inválidos são descartados
 * com uma linha de log; não existe DLQ. JSON malformado nem chega aqui: é descartado pelo
 * LogAndContinueExceptionHandler configurado no MovieStreamsApp.
 */
public final class ObservationValidator {
    private ObservationValidator() {}

    /** Motivo da rejeição, ou null se a observação é válida para este ambiente. */
    public static String rejectionReason(String key, MovieEvent e, String expectedSource) {
        if (e == null) return "empty value";
        if (!MovieEvent.TYPE.equals(e.eventType())) return "unexpected eventType " + e.eventType();
        if (e.schemaVersion() != MovieEvent.SCHEMA_VERSION)
            return "unsupported schemaVersion " + e.schemaVersion() + " (old contracts are not migrated)";
        if (!expectedSource.equals(e.source())) return "source " + e.source() + " does not belong to this environment";
        if (e.movieId() <= 0) return "movieId must be positive";
        if (!Integer.toString(e.movieId()).equals(key)) return "key " + key + " differs from movieId " + e.movieId();
        if (e.timestamp() == null) return "missing timestamp";
        if (!Double.isFinite(e.popularity()) || e.popularity() < 0) return "invalid popularity " + e.popularity();
        if (!Double.isFinite(e.rating()) || e.rating() < 0 || e.rating() > 10) return "invalid rating " + e.rating();
        if (e.voteCount() < 0) return "invalid voteCount " + e.voteCount();
        return null;
    }

    public static boolean accept(String key, MovieEvent event, String expectedSource) {
        String reason = rejectionReason(key, event, expectedSource);
        if (reason != null) System.err.println("Rejected observation key=" + key + ": " + reason);
        return reason == null;
    }
}
