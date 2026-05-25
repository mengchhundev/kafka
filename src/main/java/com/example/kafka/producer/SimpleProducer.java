package com.example.kafka.producer;

import com.example.kafka.config.KafkaConfig;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * SimpleProducer — sends messages to a Kafka topic.
 *
 * Key concepts demonstrated:
 *   - KafkaProducer setup (bootstrap servers, serializers)
 *   - ProducerRecord  (topic, key, value)
 *   - Async send with callback (to see success / errors)
 *   - Keys for partition routing (same key → same partition)
 *   - Graceful flush + close
 */
public class SimpleProducer {

    private static final Logger log = LoggerFactory.getLogger(SimpleProducer.class);

    public static void main(String[] args) throws InterruptedException {

        // ── 1. Configure the producer ────────────────────────────────────────
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);

        // Serializers convert Java objects → bytes before sending to Kafka
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // acks=all → broker confirms message is replicated (safest)
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Retry up to 3 times on transient failures
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        // ── 2. Create the producer ───────────────────────────────────────────
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            log.info("Producer started — sending 10 messages to topic '{}'", KafkaConfig.TOPIC);

            for (int i = 1; i <= 10; i++) {

                // KEY drives which partition the message goes to.
                // Messages with the same key always land in the same partition → ordered.
                String key   = "order-" + (i % 3);   // 3 rotating keys → up to 3 partitions used
                String value = "Hello Kafka, message #" + i;

                // ── 3. Build a ProducerRecord ────────────────────────────────
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(KafkaConfig.TOPIC, key, value);

                // ── 4. Send asynchronously with a callback ───────────────────
                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        // Success — metadata tells us exactly where the message landed
                        log.info("✅ Sent  key='{}' value='{}' → topic={} partition={} offset={}",
                                record.key(), record.value(),
                                metadata.topic(), metadata.partition(), metadata.offset());
                    } else {
                        log.error("❌ Failed to send message", exception);
                    }
                });

                Thread.sleep(500); // small delay so logs are easy to read
            }

            // ── 5. Flush ensures all buffered messages are actually sent ─────
            producer.flush();
            log.info("All messages sent. Producer closing.");

        } // KafkaProducer.close() called automatically here (try-with-resources)
    }
}
