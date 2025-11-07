package szp.rafael.example.rrpart.stream;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import szp.rafael.example.rrpart.model.SensorEvent;
import szp.rafael.example.rrpart.model.SensorEventSerde;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

public class SensorTopologyTest {

    Logger logger = org.slf4j.LoggerFactory.getLogger(SensorTopologyTest.class);

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, SensorEvent> inputTopic;
    private final Serde<String> stringSerde = Serdes.String();
    private final SensorEventSerde sensorEventSerde = new SensorEventSerde();

    @BeforeEach
    public void setup() {
        Topology topology = SensorStateTopology.getTopology();

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        testDriver = new TopologyTestDriver(topology, props);

        // create test input topic (producer side)
        inputTopic = testDriver.createInputTopic(
                "sensor-events",
                stringSerde.serializer(),
                sensorEventSerde.serializer()
        );
    }

    @AfterEach
    public void tearDown() {
        if (testDriver != null) testDriver.close();
    }

    @Test
    public void topology_shouldMaterializeSensorStateInStore() {
        // given
        SensorEvent event = new SensorEvent("sensorA", "TEMP", 1630000000000L, 12.34);

        // when - pipe event into source topic
        inputTopic.pipeInput("origKey", event);

        testDriver.advanceWallClockTime(Duration.ofSeconds(30));

        // then - read store
        KeyValueStore<String, SensorEvent> store = testDriver.getKeyValueStore("sensor-state-store");

        // Because the write -> read (to() then table()) happens within the topology,
        // the testDriver will have applied the record and the store should contain the rekeyed entry.
        SensorEvent stored = store.get("sensorA/TEMP");
        assertNotNull(stored);
        assertEquals(event, stored);
    }

    @Test
    public void topologyDescribe(){
        logger.info(SensorStateTopology.getTopology().describe().toString());
    }

    @Test
    public void topology_shouldUpdateStateOnSubsequentEvents() {
        SensorEvent first = new SensorEvent("sensorA", "TEMP", 1630000000000L, 12.34);
        SensorEvent second = new SensorEvent("sensorA", "TEMP", 1630000001000L, 99.9);

        inputTopic.pipeInput("k1", first);
        inputTopic.pipeInput("k2", second);
        testDriver.advanceWallClockTime(Duration.ofSeconds(30));

        KeyValueStore<String, SensorEvent> store = testDriver.getKeyValueStore("sensor-state-store");
        SensorEvent stored = store.get("sensorA/TEMP");
        assertNotNull(stored);
        assertEquals(second, stored);
    }

    @Test
    public void topology_shouldRemoveOnTombstone() {
        SensorEvent first = new SensorEvent("sensorB", "HUM", 1630000000000L, 50.0);
        inputTopic.pipeInput("k1", first);

        // send tombstone (null value) with same rekeyed key
        // Important: we must send null as value; key at source can be anything, rekey will form target key
        inputTopic.pipeInput("k2", (SensorEvent) null);

        KeyValueStore<String, SensorEvent> store = testDriver.getKeyValueStore("sensor-state-store");

        // After tombstone, the corresponding key should be removed (store.get returns null)
        // Note: because we rekey at source, the tombstone's source value is null -> selectKey cannot compute new key.
        // To model a tombstone removal for a particular rekeyed key, you'd normally write directly to the repartitioned topic.
        // However for the purpose of this unit test, we simulate by producing an event then producing a tombstone
        // directly to the repartitioned topic:
        testDriver.createInputTopic(
                "sensor-state-repartitioned",
                stringSerde.serializer(),
                sensorEventSerde.serializer()
        ).pipeInput("sensorB/HUM", null);

        SensorEvent stored = store.get("sensorB/HUM");
        assertNull(stored);
    }

    @Test
    public void topology_shouldHaveNumberOfExpectedEvents() {

        ThreadLocalRandom random = ThreadLocalRandom.current();
        int numSensors = random.nextInt(5);
        java.util.List<String> events = Arrays.asList("TEMP", "HUM", "PRESSURE");

        for(int i = 0; i < numSensors; i++) {
            for(int j = 0; j < events.size(); j++) {
                inputTopic.pipeInput("sensor"+i, new SensorEvent("sensor"+i, events.get(j), Instant.now().toEpochMilli()+ random.nextLong(1000L), random.nextDouble()));
            }
        }
        testDriver.advanceWallClockTime(Duration.ofMinutes(30));

        KeyValueStore<String, SensorEvent> store = testDriver.getKeyValueStore("sensor-state-store");

        int count = 0;
        try(KeyValueIterator<String, SensorEvent> all = store.all()){
            while(all.hasNext()){
                count++;
                KeyValue<String, SensorEvent> next = all.next();
                logger.debug("{}", next);
            }
        }
        assertEquals(numSensors*3,count);
    }
}

