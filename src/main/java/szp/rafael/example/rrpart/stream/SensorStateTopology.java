package szp.rafael.example.rrpart.stream;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.common.utils.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import szp.rafael.example.rrpart.model.SensorEvent;
import szp.rafael.example.rrpart.model.SensorEventSerde;

import java.util.Properties;

public class SensorStateTopology {

    static final Logger logger = LoggerFactory.getLogger(SensorStateTopology.class);

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "sensor-state-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        KafkaStreams streams = new KafkaStreams(getTopology(), props);
        streams.start();
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    public static Topology getTopology(){

        // configure default value serde as needed

        StreamsBuilder builder = new StreamsBuilder();

        final var sensorEventSerde = new SensorEventSerde(); // seu Serde

        // 1) Ler os eventos originais
        KStream<String, SensorEvent> events = builder.stream(
                "sensor-events",
                Consumed.with(Serdes.String(), sensorEventSerde)
        );

        // 2) Re-key: nova key = "sensor_id/event_type"
        KStream<String, SensorEvent> bySensorAndType = events
                .filter((key, value) -> value != null)
                .selectKey((oldKey, value) -> value.getSensorId() + "/" + value.getEventType());

        // 3) Forçar reparticionamento físico: escrever no tópico reparticionado
        bySensorAndType.to(
                "sensor-state-repartitioned",
                Produced.with(Serdes.String(), sensorEventSerde,new SensorIdStreamPartitioner())
        );

        // 4) Ler o tópico reparticionado (que foi escrito no passo anterior)
        //    e materializá-lo como KTable (tópico deve ser cleanup.policy=compact)
        KTable<String, SensorEvent> sensorTable = builder.table(
                "sensor-state-repartitioned",
                Consumed.with(Serdes.String(), sensorEventSerde),
                Materialized.<String, SensorEvent, KeyValueStore<Bytes, byte[]>>as("sensor-state-store")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(sensorEventSerde)
        );

        // uso exemplo
        sensorTable.toStream().peek((k, v) -> logger.info("update: {} -> {}", k, v),Named.as("peek"));
        return builder.build();
    }
}

