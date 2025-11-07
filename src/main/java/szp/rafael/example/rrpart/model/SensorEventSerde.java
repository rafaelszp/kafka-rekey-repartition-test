package szp.rafael.example.rrpart.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

public class SensorEventSerde implements Serde<SensorEvent> {

    private final SensorEventSerializer serializer = new SensorEventSerializer();
    private final SensorEventDeserializer deserializer = new SensorEventDeserializer();

    @Override
    public Serializer<SensorEvent> serializer() {
        return serializer;
    }

    @Override
    public Deserializer<SensorEvent> deserializer() {
        return deserializer;
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        serializer.configure(configs, isKey);
        deserializer.configure(configs, isKey);
    }

    @Override
    public void close() {
        serializer.close();
        deserializer.close();
    }

    public static class SensorEventSerializer implements Serializer<SensorEvent> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) { }

        @Override
        public byte[] serialize(String topic, SensorEvent data) {
            if (data == null) return null;
            try {
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new SerializationException("Error serializing SensorEvent", e);
            }
        }

        @Override
        public void close() { }
    }

    public static class SensorEventDeserializer implements Deserializer<SensorEvent> {
        private final ObjectMapper mapper = new ObjectMapper();

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) { }

        @Override
        public SensorEvent deserialize(String topic, byte[] data) {
            if (data == null || data.length == 0) return null;
            try {
                return mapper.readValue(data, SensorEvent.class);
            } catch (Exception e) {
                throw new SerializationException("Error deserializing SensorEvent", e);
            }
        }

        @Override
        public void close() { }
    }
}
