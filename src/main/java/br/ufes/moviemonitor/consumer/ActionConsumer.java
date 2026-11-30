package br.ufes.moviemonitor.consumer;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.KafkaSupport;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.config.Json;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.time.Duration;
import java.util.List;

public final class ActionConsumer {
    public static void main(String[] args) throws Exception {
        var mapper = Json.mapper();
        try (var consumer = KafkaSupport.consumer("movie-action-consumer")) {
            consumer.subscribe(List.of(Config.DERIVED_TOPIC)); System.out.println("ActionConsumer subscribed to " + Config.DERIVED_TOPIC);
            while (true) for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                MovieAlertEvent e = mapper.readValue(record.value(), MovieAlertEvent.class);
                System.out.printf("========================================%n%s%nMovie: %s%nDetails: %s%n========================================%n", e.eventType(), e.title(), e.details());
                KafkaSupport.commitProcessed(consumer, record);
            }
        }
    }
}
