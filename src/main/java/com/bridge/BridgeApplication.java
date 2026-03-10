package com.bridge;

import com.bridge.config.AppConfig;
import com.bridge.consumer.KafkaConsumerService;
import com.bridge.parser.MessageParserRegistry;
import com.bridge.redis.RedisService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CountDownLatch;

/**
 * Kafka → Redis Bridge — application entry point.
 *
 * <h2>Startup sequence</h2>
 * <ol>
 *   <li>Load {@link AppConfig} via SmallRye Config (validates all XPath expressions)</li>
 *   <li>Discover {@link com.bridge.parser.MessageParser} implementations via ServiceLoader</li>
 *   <li>Open Redis connection pool and verify connectivity</li>
 *   <li>Start the Kafka consumer daemon thread</li>
 *   <li>Block until JVM shutdown signal</li>
 * </ol>
 *
 * <h2>Graceful shutdown</h2>
 * The JVM shutdown hook:
 * <ol>
 *   <li>Calls {@link KafkaConsumerService#stop()} — wakes the consumer, commits
 *       in-flight offsets, and closes the Kafka client.</li>
 *   <li>Closes the Redis connection pool.</li>
 * </ol>
 */
public class BridgeApplication {

    private static final Logger log = LoggerFactory.getLogger(BridgeApplication.class);

    public static void main(String[] args) throws InterruptedException {
        log.info("Starting Kafka→Redis Bridge (Java {})", Runtime.version());

        // 1. Configuration (also validates all XPath expressions at this point)
        AppConfig config = AppConfig.load();

        // 2. Parser registry (ServiceLoader discovery + built-in XML/XPath parser)
        MessageParserRegistry parserRegistry =
                MessageParserRegistry.discover(config.parser());
        log.info("Parser registry ready — {} parser(s) registered", parserRegistry.size());

        // 3. Redis
        RedisService redisService = new RedisService(config.redis());

        // 4. Kafka consumer
        KafkaConsumerService consumerService =
                new KafkaConsumerService(config.kafka(), redisService, parserRegistry);

        // 5. Graceful shutdown hook
        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received — stopping bridge");
            consumerService.stop();
            redisService.close();
            shutdownLatch.countDown();
        }, "shutdown-hook"));

        // 6. Start
        consumerService.start();
        log.info("Bridge running — waiting for shutdown signal");

        shutdownLatch.await();
        log.info("Bridge stopped cleanly");
    }
}
