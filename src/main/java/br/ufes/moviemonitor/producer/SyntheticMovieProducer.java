package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.Json;
import br.ufes.moviemonitor.config.KafkaSupport;
import br.ufes.moviemonitor.model.MovieEvent;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Simulador: publica os cenários de SyntheticMovieGenerator em sim.movie-events, em ordem cronológica,
 * e termina. O timestamp do registro Kafka é o instante observado (event-time). SIMULATOR_STEP_DELAY_MS
 * controla apenas o ritmo real de publicação, não o event-time.
 */
public final class SyntheticMovieProducer {
    private SyntheticMovieProducer() {}

    public static void main(String[] args) throws Exception {
        if (!Config.SIMULATION) throw new IllegalStateException("SyntheticMovieProducer only runs with MONITOR_MODE=sim");
        int delay = Config.integer("SIMULATOR_STEP_DELAY_MS", 250);
        if (delay < 0) throw new IllegalArgumentException("SIMULATOR_STEP_DELAY_MS must not be negative");
        var generator = new SyntheticMovieGenerator();
        var mapper = Json.mapper();
        try (var producer = KafkaSupport.producer()) {
            System.out.printf("Simulating %d movies, %d steps of %s from %s to %s (delay %d ms per step)%n",
                    generator.movieCount(), SyntheticMovieGenerator.STEPS, SyntheticMovieGenerator.STEP,
                    SyntheticMovieGenerator.START, Config.MOVIE_TOPIC, delay);
            for (int step = 0; step < SyntheticMovieGenerator.STEPS; step++) {
                for (MovieEvent event : generator.batch(step)) {
                    producer.send(new ProducerRecord<>(Config.MOVIE_TOPIC, null, event.timestamp().toEpochMilli(),
                            Integer.toString(event.movieId()), mapper.writeValueAsString(event))).get();
                }
                if (step % 48 == 0) System.out.println("Simulated event-time " + generator.batch(step).get(0).timestamp());
                Thread.sleep(delay);
            }
            System.out.println("Simulation finished; reset with scripts/reset-sim.sh to run it again.");
        }
    }
}
