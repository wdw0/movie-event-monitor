package br.ufes.moviemonitor.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public record MovieAlertEvent(String eventType, int movieId, String title,
                              Instant timestamp, Map<String, Object> details) {
}
