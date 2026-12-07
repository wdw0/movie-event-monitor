package br.ufes.moviemonitor.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.Map;

/**
 * Evento composto produzido pelo Kafka Streams (S01, S02, S03 e S05).
 *
 * timestamp é o tempo de negócio (fim observado; para pares, o maior dos fins). detectedAt é o relógio
 * de processamento e não participa do eventId. details carrega as evidências de cada situação.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MovieAlertEvent(String eventType, int movieId, String title, Instant timestamp,
                              Map<String, Object> details, String eventId, int schemaVersion,
                              String source, Instant detectedAt) {
    public static final int SCHEMA_VERSION = 2;
}
