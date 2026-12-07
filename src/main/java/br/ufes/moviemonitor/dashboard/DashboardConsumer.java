package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.Json;
import br.ufes.moviemonitor.config.KafkaSupport;
import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.List;

/** Consome os dois tópicos do ambiente ativo com um grupo próprio e apenas alimenta o DashboardState. */
public final class DashboardConsumer implements Runnable {
    private final DashboardState state;
    private volatile KafkaConsumer<String, String> consumer;

    public DashboardConsumer(DashboardState state) { this.state = state; }

    /** Interrompe o poll; o consumidor é fechado e sai do grupo imediatamente. */
    public void shutdown() {
        var current = consumer;
        if (current != null) current.wakeup();
    }

    @Override public void run() {
        var mapper = Json.mapper();
        try (var consumer = KafkaSupport.consumer(Config.DASHBOARD_GROUP)) {
            this.consumer = consumer;
            // A projeção vive em memória: ao receber partições, relê os tópicos desde o início para
            // reconstruí-la (a deduplicação por eventId absorve a releitura).
            consumer.subscribe(List.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC), new ConsumerRebalanceListener() {
                @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}
                @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) { consumer.seekToBeginning(partitions); }
            });
            System.out.println("Dashboard group " + Config.DASHBOARD_GROUP + " subscribed to "
                    + Config.MOVIE_TOPIC + " and " + Config.DERIVED_TOPIC);
            while (!Thread.currentThread().isInterrupted()) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    try {
                        if (Config.MOVIE_TOPIC.equals(record.topic())) {
                            state.accept(mapper.readValue(record.value(), MovieEvent.class));
                        } else if (Config.DERIVED_TOPIC.equals(record.topic())) {
                            state.accept(mapper.readValue(record.value(), MovieAlertEvent.class));
                        }
                    } catch (Exception e) {
                        System.err.println("Dashboard skipped invalid record " + record.topic() + "@" + record.offset() + ": " + e.getMessage());
                    }
                    KafkaSupport.commitProcessed(consumer, record);
                }
            }
        } catch (WakeupException e) {
            System.out.println("Dashboard Kafka consumer closed");
        } catch (Exception e) {
            System.err.println("Dashboard Kafka consumer stopped: " + e.getMessage());
        }
    }
}
