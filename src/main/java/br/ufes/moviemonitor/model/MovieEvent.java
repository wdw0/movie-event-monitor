package br.ufes.moviemonitor.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.List;

/**
 * Observação primitiva MOVIE_UPDATE (snapshot periódico de um filme).
 *
 * Os campos do Projeto 1 foram preservados. A versão 2 acrescenta apenas identificação (eventId),
 * versionamento (schemaVersion) e origem (source). Registros sem schemaVersion=2 são rejeitados pelo
 * Kafka Streams; não há migração de eventos antigos.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MovieEvent(String eventType, int movieId, String title, String releaseDate,
                         double rating, int voteCount, double popularity, Instant timestamp,
                         List<String> genres, String eventId, int schemaVersion, String source) {
    public static final String TYPE = "MOVIE_UPDATE";
    public static final int SCHEMA_VERSION = 2;

    /** Cria uma observação v2 com ID determinístico: fonte, filme e instante observado. */
    public static MovieEvent observation(String source, int movieId, String title, String releaseDate,
                                         double rating, int voteCount, double popularity, Instant timestamp,
                                         List<String> genres) {
        String id = source + ":" + movieId + ":" + timestamp.toEpochMilli();
        return new MovieEvent(TYPE, movieId, title, releaseDate, rating, voteCount, popularity, timestamp,
                genres == null ? List.of() : List.copyOf(genres), id, SCHEMA_VERSION, source);
    }
}
