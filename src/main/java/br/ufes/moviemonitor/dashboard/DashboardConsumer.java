package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.Json;
import br.ufes.moviemonitor.config.KafkaSupport;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.time.Duration;
import java.util.List;

public final class DashboardConsumer implements Runnable {
    private final DashboardState state;

    public DashboardConsumer(DashboardState state) { this.state = state; }

    @Override public void run() {
        var mapper = Json.mapper();
        try (var consumer = KafkaSupport.consumer(Config.DASHBOARD_GROUP)) {
            consumer.subscribe(List.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC));
            System.out.println("Dashboard group " + Config.DASHBOARD_GROUP + " subscribed to both movie topics");
            while (!Thread.currentThread().isInterrupted()) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (Config.MOVIE_TOPIC.equals(record.topic())) {
                        state.accept(mapper.readValue(record.value(), MovieEvent.class));
                    } else if (Config.DERIVED_TOPIC.equals(record.topic())) {
                        state.accept(mapper.readValue(record.value(), MovieAlertEvent.class));
                    }
                    KafkaSupport.commitProcessed(consumer, record);
                }
            }
        } catch (Exception e) {
            System.err.println("Dashboard Kafka consumer stopped: " + e.getMessage());
        }
    }
}
