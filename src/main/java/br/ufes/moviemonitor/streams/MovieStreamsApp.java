package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Config;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;

import java.time.Duration;
import java.util.Properties;

public final class MovieStreamsApp {
    private MovieStreamsApp() {}

    /**
     * Configuração do Kafka Streams. Garantia at-least-once (padrão): um resultado pode ser repetido
     * fisicamente após falha, e o eventId determinístico permite reconhecer essa repetição.
     */
    public static Properties properties() {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, Config.STREAMS_APPLICATION_ID);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, Config.BOOTSTRAP);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, Config.STREAMS_STATE_DIR);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LoggingDeserializationHandler.class.getName());
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, Config.STREAMS_REPLICATION_FACTOR);
        // O simulador usa event-time fixo no passado. A retenção dos changelogs de janela é calculada a partir
        // do timestamp dos registros; sem esta folga o Kafka apagaria o changelog e a restauração após uma
        // falha perderia janelas ainda abertas. No ambiente real (timestamps atuais) vale o padrão.
        if (Config.SIMULATION)
            properties.put(StreamsConfig.WINDOW_STORE_CHANGE_LOG_ADDITIONAL_RETENTION_MS_CONFIG, Duration.ofDays(3650).toMillis());
        return properties;
    }

    public static void main(String[] args) {
        var topology = MovieStreamsTopology.build();
        System.out.println("Mode " + Config.MODE + ": " + Config.MOVIE_TOPIC + " -> " + Config.DERIVED_TOPIC
                + " (application.id=" + Config.STREAMS_APPLICATION_ID + ")");
        System.out.println(topology.describe());
        KafkaStreams streams = new KafkaStreams(topology, properties());
        streams.setStateListener((newState, oldState) -> System.out.println("Kafka Streams: " + oldState + " -> " + newState));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close(Duration.ofSeconds(10))));
        streams.start();
    }
}
