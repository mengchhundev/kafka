package com.example.kafka.consumer;

import com.example.kafka.config.KafkaConfig;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * SimpleConsumer — reads messages from a Kafka topic.
 *
 * Key concepts demonstrated:
 *   - KafkaConsumer setup (bootstrap servers, deserializers, group.id)
 *   - subscribe() to a topic
 *   - poll() loop — the heart of every Kafka consumer
 *   - ConsumerRecord fields (topic, partition, offset, key, value)
 *   - Auto-commit vs manual commit (see MANUAL_COMMIT flag)
 *   - Graceful shutdown with wakeup()
 *   - Consumer group offset tracking
 */
public class SimpleConsumer {

    private static final Logger log = LoggerFactory.getLogger(SimpleConsumer.class);

    // Set to true to see how manual offset committing works
    private static final boolean MANUAL_COMMIT = false;

    public static void main(String[] args) {

        // ── 1. Configure the consumer ────────────────────────────────────────
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, KafkaConfig.GROUP_ID);

        // Deserializers convert bytes from Kafka → Java objects
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // earliest → read from the very beginning if no committed offset exists
        // latest   → only read new messages arriving after this consumer starts
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        if (MANUAL_COMMIT) {
            // Disable auto-commit so we control when offsets are committed
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        } else {
            // Auto-commit every 5 seconds (default Kafka behaviour)
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
            props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "5000");
        }

        // ── 2. Create the consumer ───────────────────────────────────────────
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // Graceful shutdown: calling wakeup() from a shutdown hook breaks the poll() loop
        final Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown detected — waking up consumer...");
            consumer.wakeup();          // throws WakeupException inside poll()
            try { mainThread.join(); } catch (InterruptedException ignored) {}
        }));

        try {
            // ── 3. Subscribe to the topic ────────────────────────────────────
            consumer.subscribe(List.of(KafkaConfig.TOPIC));
            log.info("Consumer started — listening on topic '{}' (group='{}')",
                    KafkaConfig.TOPIC, KafkaConfig.GROUP_ID);

            // ── 4. Poll loop ─────────────────────────────────────────────────
            while (true) {
                // poll() blocks for up to 1 s waiting for new messages.
                // It also sends heartbeats to the broker so the group knows we're alive.
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));

                if (records.isEmpty()) {
                    log.info("No new messages... waiting");
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    // ── 5. Inspect each record ───────────────────────────────
                    log.info("📨 Received  partition={} offset={} key='{}' value='{}'",
                            record.partition(), record.offset(),
                            record.key(), record.value());
                }

                // ── 6. Manual commit (only when MANUAL_COMMIT=true) ──────────
                if (MANUAL_COMMIT) {
                    consumer.commitSync();   // blocks until broker confirms the commit
                    log.info("✅ Offsets committed manually");
                }
            }

        } catch (WakeupException e) {
            // Expected — thrown by wakeup() during shutdown; not an error
            log.info("WakeupException caught — consumer is shutting down");
        } finally {
            // commitSync() here ensures the last batch offsets are saved before exit
            consumer.close();
            log.info("Consumer closed.");
        }
    }
}
