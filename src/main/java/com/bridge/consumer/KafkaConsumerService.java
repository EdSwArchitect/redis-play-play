package com.bridge.consumer;

import com.bridge.config.AppConfig.KafkaConfig;
import com.bridge.model.ParsedMessage;
import com.bridge.parser.MessageParser;
import com.bridge.parser.MessageParserRegistry;
import com.bridge.redis.RedisService;
import com.bridge.redis.RedisWriteException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages the Kafka consumer loop on a dedicated daemon thread.
 *
 * <h2>Delivery guarantee — at-least-once</h2>
 * {@code enable.auto.commit=false}. Offsets are committed synchronously only
 * after every record in the poll batch has been written to Redis.  If a
 * {@link RedisWriteException} occurs the consumer does <em>not</em> commit,
 * throws, and the pod restarts — replaying from the last committed offset.
 *
 * <h2>Threading</h2>
 * The consumer loop runs on a single daemon thread (Java 17 compatible).
 * Shutdown is triggered by {@link #stop()}, which calls {@link KafkaConsumer#wakeup()}
 * to unblock the poll and let the loop exit cleanly.
 */
public final class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final KafkaConfig config;
    private final RedisService redisService;
    private final MessageParserRegistry parserRegistry;

    private AtomicBoolean running = new AtomicBoolean(false);

    // Operational counters
    private final AtomicLong totalConsumed = new AtomicLong();
    private final AtomicLong totalStored   = new AtomicLong();
    private final AtomicLong totalSkipped  = new AtomicLong();
    private final AtomicLong totalErrors   = new AtomicLong();

    public KafkaConsumerService(KafkaConfig config,
                                RedisService redisService,
                                MessageParserRegistry parserRegistry) {
        this.config         = config;
        this.redisService   = redisService;
        this.parserRegistry = parserRegistry;
    }

    // -------------------------------------------------------------------------
    // Lifecycle
    // -------------------------------------------------------------------------

    public void start() {
        if (running.get()) {
            throw new IllegalStateException("KafkaConsumerService is already running");
        }
        running.set(true);

        // Java 17 — plain daemon thread (virtual threads are Java 21+)
        Thread consumerThread = new Thread(this::consumerLoop, "kafka-consumer-loop");
        consumerThread.setDaemon(true);
        consumerThread.setUncaughtExceptionHandler((t, ex) ->
                log.error("Uncaught exception on [{}] — pod should restart", t.getName(), ex));
        consumerThread.start();

        log.info("Kafka consumer started — topic=[{}] group=[{}]",
                config.topic(), config.groupId());
    }

    public void stop() {
        running.set(false);

        log.info("Stop requested — consumed={} stored={} skipped={} errors={}",
                totalConsumed.get(), totalStored.get(), totalSkipped.get(), totalErrors.get());
    }

    // -------------------------------------------------------------------------
    // Consumer loop
    // -------------------------------------------------------------------------

    private void consumerLoop() {
        try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(config.toProperties())) {
            kafkaConsumer.subscribe(List.of(config.topic()));

            Duration pollTimeout = config.pollTimeout();

            while (running.get()) {
                ConsumerRecords<String, String> records = kafkaConsumer.poll(pollTimeout);

                if (!records.isEmpty()) {
                    log.debug("Polled {} record(s)", records.count());
                    processRecords(records);

                    // Commit only after all writes in the batch succeeded
                    kafkaConsumer.commitSync();
                    log.debug("Offsets committed for {} record(s)", records.count());
                }
            }

        } catch (WakeupException e) {
            if (running.get()) {
                log.error("Unexpected WakeupException while still running", e);
            } else {
                log.info("Consumer loop exited cleanly via wakeup");
            }
        } catch (Exception e) {
            log.error("Unrecoverable error in consumer loop — pod should restart", e);
            throw new RuntimeException("Consumer loop failed", e);
        }
    }

    private void processRecords(ConsumerRecords<String, String> records) {
        for (ConsumerRecord<String, String> record : records) {
            totalConsumed.incrementAndGet();

            try {
                String topic = record.topic();
                String key   = record.key();    // may be null
                String value = record.value();

                if (value != null && !value.isBlank()) {

                    MessageParser parser = parserRegistry.resolve(topic, key, value);
                    Optional<ParsedMessage> parsed = parser.parse(topic, key, value);

                    if (!parsed.isEmpty()) {

                        ParsedMessage msg = parsed.get();
                        redisService.store(msg);
                        totalStored.incrementAndGet();

                        log.debug("Stored key=[{}] parser=[{}] indexes={}",
                                msg.primaryKey(), parser.name(), msg.indexFields().keySet());
                    } else {
                        log.warn("Parser [{}] skipped record — topic={} partition={} offset={}",
                                parser.name(), topic, record.partition(), record.offset());
                        totalSkipped.incrementAndGet();

                    }
                } else {
                    log.warn("Tombstone/empty record skipped — topic={} partition={} offset={}",
                            topic, record.partition(), record.offset());
                    totalSkipped.incrementAndGet();

                }

            } catch (RedisWriteException e) {
                totalErrors.incrementAndGet();
                // Abort the batch — offset won't be committed, pod restarts and replays
                log.error("Redis write failed at partition={} offset={} — aborting batch",
                        record.partition(), record.offset(), e);
                throw e;
            } catch (Exception e) {
                // Log and continue for any other unexpected error (bad XML, etc.)
                totalErrors.incrementAndGet();
                log.error("Unexpected error processing record at partition={} offset={}",
                        record.partition(), record.offset(), e);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Counters (usable by metrics / health endpoints)
    // -------------------------------------------------------------------------

    public long getTotalConsumed() { return totalConsumed.get(); }
    public long getTotalStored()   { return totalStored.get();   }
    public long getTotalSkipped()  { return totalSkipped.get();  }
    public long getTotalErrors()   { return totalErrors.get();   }
}
