package szp.rafael.example.rrpart.model;

import java.util.Objects;

public class SensorEvent {
    private String sensorId;
    private String eventType;
    private long timestamp;
    private double value;

    public SensorEvent() { }

    public SensorEvent(String sensorId, String eventType, long timestamp, double value) {
        this.sensorId = sensorId;
        this.eventType = eventType;
        this.timestamp = timestamp;
        this.value = value;
    }

    public String getSensorId() { return sensorId; }
    public void setSensorId(String sensorId) { this.sensorId = sensorId; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public double getValue() { return value; }
    public void setValue(double value) { this.value = value; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        SensorEvent that = (SensorEvent) o;
        return timestamp == that.timestamp
                && Double.compare(that.value, value) == 0
                && Objects.equals(sensorId, that.sensorId)
                && Objects.equals(eventType, that.eventType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sensorId, eventType, timestamp, value);
    }

    @Override
    public String toString() {
        return "SensorEvent{" +
                "sensorId='" + sensorId + '\'' +
                ", eventType='" + eventType + '\'' +
                ", timestamp=" + timestamp +
                ", value=" + value +
                '}';
    }
}
