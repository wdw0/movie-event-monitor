package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.config.Json;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Serde JSON (Jackson) para os records do projeto.
 *
 * A leitura é estrita: um campo ausente ou numérico nulo é erro, e não vira zero. O erro de
 * desserialização é tratado pelo LogAndContinueExceptionHandler, que descarta o registro e segue.
 */
public final class JsonSerde<T> {
    private final Serde<T> serde;

    public JsonSerde(Class<T> type) {
        ObjectMapper mapper = Json.mapper()
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
        Serializer<T> serializer = (topic, value) -> {
            if (value == null) return null;
            try { return mapper.writeValueAsBytes(value); }
            catch (Exception e) { throw new IllegalArgumentException("Could not serialize " + type.getSimpleName(), e); }
        };
        Deserializer<T> deserializer = (topic, bytes) -> {
            if (bytes == null) return null;
            try { return mapper.readValue(bytes, type); }
            catch (Exception e) { throw new IllegalArgumentException("Could not deserialize " + type.getSimpleName() + ": " + e.getMessage(), e); }
        };
        this.serde = Serdes.serdeFrom(serializer, deserializer);
    }

    public Serde<T> serde() { return serde; }
}
