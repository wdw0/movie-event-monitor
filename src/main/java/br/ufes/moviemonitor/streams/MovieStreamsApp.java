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

    public static void main(String[] args) {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, Config.STREAMS_APPLICATION_ID);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, Config.BOOTSTRAP);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, Config.STREAMS_STATE_DIR);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, Config.STREAMS_REPLICATION_FACTOR);

        var topology = MovieStreamsTopology.build();
        System.out.println(topology.describe());
        KafkaStreams streams = new KafkaStreams(topology, properties);
        streams.setStateListener((newState, oldState) -> System.out.println("Kafka Streams: " + oldState + " -> " + newState));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close(Duration.ofSeconds(10))));
        streams.start();
    }
}
