package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.Json;
import br.ufes.moviemonitor.config.KafkaSupport;
import br.ufes.moviemonitor.model.MovieEvent;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Instant;

public final class SyntheticMovieProducer {
    private SyntheticMovieProducer() {}

    public static void main(String[] args) throws Exception {
        int interval = Config.SYNTHETIC_INTERVAL_MS;
        if (interval < 1) throw new IllegalArgumentException("SYNTHETIC_INTERVAL_MS must be at least 1");
        var generator = new SyntheticMovieGenerator();
        var mapper = Json.mapper();
        long tick = 0;
        try (var producer = KafkaSupport.producer()) {
            System.out.println("Publishing " + generator.catalogSize() + " deterministic synthetic movie observations every " + interval
                    + " ms to " + Config.MOVIE_TOPIC);
            while (!Thread.currentThread().isInterrupted()) {
                Instant timestamp = Instant.now();
                for (MovieEvent event : generator.nextBatch(tick, timestamp)) {
                    String value = mapper.writeValueAsString(event);
                    producer.send(new ProducerRecord<>(Config.MOVIE_TOPIC, null, timestamp.toEpochMilli(),
                            Integer.toString(event.movieId()), value)).get();
                    System.out.printf("Published synthetic MOVIE_UPDATE: %s (id=%d)%n", event.title(), event.movieId());
                }
                tick++;
                Thread.sleep(interval);
            }
        }
    }
}
