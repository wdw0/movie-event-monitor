package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.config.*;

public final class MovieProducer {
    public static void main(String[] args) throws Exception {
        String key = Config.get("TMDB_API_KEY", "");
        if (key.isBlank()) throw new IllegalStateException("Set TMDB_API_KEY before starting MovieProducer");
        int interval = Config.integer("POLL_INTERVAL_MS", 30_000), pages = Config.integer("TMDB_PAGES", 1);
        TmdbClient tmdb = new TmdbClient(key);
        try (var producer = KafkaSupport.producer()) {
            System.out.println("Polling TMDB every " + interval + " ms; topic=" + Config.MOVIE_TOPIC);
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    tmdb.popularMovies(pages).forEach(event -> {
                        KafkaSupport.sendAndWait(producer, Config.MOVIE_TOPIC, Integer.toString(event.movieId()), Json.write(event));
                        System.out.printf("Published %s: %s%n", event.eventType(), event.title());
                    });
                } catch (Exception e) { System.err.println("Poll failed: " + e.getMessage()); }
                Thread.sleep(interval);
            }
        }
    }
}
