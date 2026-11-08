package br.ufes.moviemonitor.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public final class KafkaSupport {
    private KafkaSupport() {}
    public static KafkaProducer<String, String> producer() {
        Properties p = new Properties(); p.put("bootstrap.servers", Config.BOOTSTRAP);
        p.put("key.serializer", StringSerializer.class.getName()); p.put("value.serializer", StringSerializer.class.getName());
        p.put("acks", "all"); return new KafkaProducer<>(p);
    }
    public static KafkaConsumer<String, String> consumer(String group) {
        Properties p = new Properties(); p.put("bootstrap.servers", Config.BOOTSTRAP); p.put("group.id", group);
        p.put("key.deserializer", StringDeserializer.class.getName()); p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("auto.offset.reset", "earliest"); p.put("enable.auto.commit", "false");
        return new KafkaConsumer<>(p);
    }

    /** Polls until interrupted, handing each batch to the pipeline and committing after it completes. */
    public static void consumeLoop(KafkaConsumer<String, String> consumer, Consumer<Stream<ConsumerRecord<String, String>>> pipeline) {
        while (!Thread.currentThread().isInterrupted()) {
            var records = consumer.poll(Duration.ofMillis(500));
            // Sequential on purpose: Kafka order matters and some pipelines keep state.
            pipeline.accept(StreamSupport.stream(records.spliterator(), false));
            if (!records.isEmpty()) consumer.commitSync();
        }
    }

    public static void sendAndWait(KafkaProducer<String, String> producer, String topic, String key, String value) {
        try {
            producer.send(new ProducerRecord<>(topic, key, value)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing to " + topic, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Failed to publish to " + topic + ": " + e.getCause().getMessage(), e);
        }
    }
}
