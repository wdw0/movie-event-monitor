package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.config.*;
import br.ufes.moviemonitor.model.MovieEvent;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Instant;

/**
 * Produtor real: consulta o Discover da TMDB (até TMDB_PAGES páginas, 20 filmes cada) a cada
 * POLL_INTERVAL_MS e publica observações v2 em movie-events. Uma falha de consulta (incluindo HTTP 429)
 * só é registrada; nunca vira observação com valores zerados.
 */
public final class MovieProducer {
    public static void main(String[] args) throws Exception {
        if (Config.SIMULATION) throw new IllegalStateException("MovieProducer only runs with MONITOR_MODE=real");
        String key = Config.get("TMDB_API_KEY", "");
        if (key.isBlank()) throw new IllegalStateException("Set TMDB_API_KEY before starting MovieProducer");
        int interval = Config.integer("POLL_INTERVAL_MS", 1_800_000), pages = Config.integer("TMDB_PAGES", 5);
        TmdbClient tmdb = new TmdbClient(key); var mapper = Json.mapper();
        try (var producer = KafkaSupport.producer()) {
            System.out.println("Polling TMDB Discover (" + pages + " pages) every " + interval + " ms; topic=" + Config.MOVIE_TOPIC);
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Instant observedAt = Instant.now();
                    var events = tmdb.popularMovies(pages, observedAt);
                    for (MovieEvent event : events) {
                        producer.send(new ProducerRecord<>(Config.MOVIE_TOPIC, null, event.timestamp().toEpochMilli(),
                                Integer.toString(event.movieId()), mapper.writeValueAsString(event))).get();
                    }
                    System.out.printf("Published %d observations at %s%n", events.size(), observedAt);
                } catch (Exception e) { System.err.println("Poll failed: " + e.getMessage()); }
                Thread.sleep(interval);
            }
        }
    }
}
