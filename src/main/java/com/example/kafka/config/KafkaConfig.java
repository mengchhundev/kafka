package com.example.kafka.config;

/**
 * Central place for all Kafka connection settings.
 * Change BOOTSTRAP_SERVERS if Kafka runs on a different host/port.
 */
public class KafkaConfig {

    // The Kafka broker address (host:port)
    public static final String BOOTSTRAP_SERVERS = "localhost:9092";

    // The topic we will produce to and consume from
    public static final String TOPIC = "learning-kafka";

    // Consumer group ID — Kafka tracks which messages each group has read
    public static final String GROUP_ID = "demo-group";

    private KafkaConfig() {} // utility class — no instantiation
}
