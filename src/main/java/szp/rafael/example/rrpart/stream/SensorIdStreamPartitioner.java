package szp.rafael.example.rrpart.stream;

import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.processor.StreamPartitioner;
import szp.rafael.example.rrpart.model.SensorEvent;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;

/**
 * StreamPartitioner compatível e com suporte ao novo contrato:
 *   Optional<Set<Integer>> partitions(String topic, String key, V value, int numPartitions)
 *
 * - Retorna um Optional contendo o conjunto (singleton) com a partição calculada a partir do sensorId.
 */
public class SensorIdStreamPartitioner implements StreamPartitioner<String, SensorEvent> {

    @Override
    public Optional<Set<Integer>> partitions(final String topic,
                                             final String key,
                                             final SensorEvent value,
                                             final int numPartitions) {
        final Integer part = computePartitionFromSensorId(key, value, numPartitions);
        if (part == null) {
            // quando não conseguimos extrair sensorId, devolvemos Optional.empty() indicando "sem preferência"
            // ou seja, usaremos o default partitioner
            return Optional.empty();
        }
        return Optional.of(Collections.singleton(part));
    }

    /**
     * Lógica comum de extração e cálculo Murmur2.
     */
    private Integer computePartitionFromSensorId(final String key, final SensorEvent value, final int numPartitions) {
        String sensorId = null;

        if (key != null && key.contains("/")) {
            sensorId = key.split("/", 2)[0];
        } else if (value != null && value.getSensorId() != null) {
            sensorId = value.getSensorId();
        }

        if (sensorId == null || sensorId.isEmpty() || numPartitions <= 0) {
            return null;
        }

        final byte[] keyBytes = sensorId.getBytes(StandardCharsets.UTF_8);
        final int hash = Utils.murmur2(keyBytes);
        return Math.floorMod(hash, numPartitions);
    }
}

