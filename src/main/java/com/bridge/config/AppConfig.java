package com.bridge.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/**
 * Strongly-typed application configuration backed by <b>SmallRye Config</b>
 * (MicroProfile Config 3.x) — no CDI / Quarkus required.
 *
 * <h2>Property-source priority (highest → lowest)</h2>
 * <ol>
 *   <li>System properties  {@code -Dbridge.kafka.topic=my-topic}</li>
 *   <li>Environment variables — SmallRye auto-maps dotted names to
 *       UPPER_SNAKE_CASE: {@code bridge.kafka.topic} ↔ {@code BRIDGE_KAFKA_TOPIC}</li>
 *   <li>{@code application.properties} on the classpath</li>
 * </ol>
 *
 * <h2>XPath index configuration example</h2>
 * <pre>
 * bridge.parser.xpath.indexes.customerId  = /Order/Header/CustomerId
 * bridge.parser.xpath.indexes.status      = /Order/Header/Status
 * bridge.parser.xpath.indexes.region      = /Order/Routing/Region
 * </pre>
 * Each entry creates a Redis Set index:
 * {@code SADD {prefix}:idx:customerId:{value}  {primaryKey}}
 */
public final class AppConfig {

    private static final Logger log = LoggerFactory.getLogger(AppConfig.class);

    private final KafkaConfig kafkaConfig;
    private final RedisConfig redisConfig;
    private final BridgeConfig bridgeConfig;
    private final ParserConfig parserConfig;

    private AppConfig(KafkaConfig kafkaConfig, RedisConfig redisConfig,
                      BridgeConfig bridgeConfig, ParserConfig parserConfig) {
        this.kafkaConfig  = kafkaConfig;
        this.redisConfig  = redisConfig;
        this.bridgeConfig = bridgeConfig;
        this.parserConfig = parserConfig;
    }

    public KafkaConfig  kafka()  { return kafkaConfig;  }
    public RedisConfig  redis()  { return redisConfig;  }
    public BridgeConfig bridge() { return bridgeConfig; }
    public ParserConfig parser() { return parserConfig; }

    // -------------------------------------------------------------------------
    // Bootstrap
    // -------------------------------------------------------------------------

    public static AppConfig load() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .addDefaultSources()       // sys-props + env vars + application.properties
                .addDefaultInterceptors()  // ${expression} expansion, profile support
                .withMapping(KafkaConfig.class)
                .withMapping(RedisConfig.class)
                .withMapping(BridgeConfig.class)
                .withMapping(ParserConfig.class)
                .build();

        KafkaConfig  kafka  = config.getConfigMapping(KafkaConfig.class);
        RedisConfig  redis  = config.getConfigMapping(RedisConfig.class);
        BridgeConfig bridge = config.getConfigMapping(BridgeConfig.class);
        ParserConfig parser = config.getConfigMapping(ParserConfig.class);

        log.info("Config loaded — topic={} redis={}:{} xpathIndexes={}",
                kafka.topic(), redis.host(), redis.port(),
                parser.xpath().indexes().keySet());

        return new AppConfig(kafka, redis, bridge, parser);
    }

    // =========================================================================
    // Kafka
    // =========================================================================

    @ConfigMapping(prefix = "bridge.kafka")
    public interface KafkaConfig {

        /** Broker list. Env: {@code BRIDGE_KAFKA_BOOTSTRAP_SERVERS} */
        @WithName("bootstrap-servers")
        @WithDefault("localhost:9092")
        List<String> bootstrapServers();

        /** Source topic. Env: {@code BRIDGE_KAFKA_TOPIC} */
        @WithDefault("bridge-input")
        String topic();

        /** Consumer group. Env: {@code BRIDGE_KAFKA_GROUP_ID} */
        @WithName("group-id")
        @WithDefault("kafka-redis-bridge")
        String groupId();

        @WithName("auto-offset-reset")
        @WithDefault("earliest")
        String autoOffsetReset();

        @WithName("max-poll-records")
        @WithDefault("500")
        int maxPollRecords();

        @WithName("poll-timeout")
        @WithDefault("PT1S")
        Duration pollTimeout();

        @WithName("key-deserializer")
        @WithDefault("org.apache.kafka.common.serialization.StringDeserializer")
        String keyDeserializer();

        @WithName("value-deserializer")
        @WithDefault("org.apache.kafka.common.serialization.StringDeserializer")
        String valueDeserializer();

        /** {@code PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL} */
        @WithName("security-protocol")
        @WithDefault("PLAINTEXT")
        String securityProtocol();

        @WithName("sasl-mechanism")
        Optional<String> saslMechanism();

        /** Inject via env var — never commit to source control. */
        @WithName("sasl-jaas-config")
        Optional<String> saslJaasConfig();

        default Properties toProperties() {
            Properties props = new Properties();
            props.put("bootstrap.servers", String.join(",", bootstrapServers()));
            props.put("group.id", groupId());
            props.put("auto.offset.reset", autoOffsetReset());
            props.put("max.poll.records", String.valueOf(maxPollRecords()));
            props.put("key.deserializer", keyDeserializer());
            props.put("value.deserializer", valueDeserializer());
            props.put("security.protocol", securityProtocol());
            props.put("enable.auto.commit", "false"); // manual commit — at-least-once
            saslMechanism().ifPresent(v  -> props.put("sasl.mechanism",    v));
            saslJaasConfig().ifPresent(v -> props.put("sasl.jaas.config",  v));
            return props;
        }
    }

    // =========================================================================
    // Redis
    // =========================================================================

    @ConfigMapping(prefix = "bridge.redis")
    public interface RedisConfig {

        @WithDefault("localhost")
        String host();

        @WithDefault("6379")
        int port();

        /** Env: {@code BRIDGE_REDIS_PASSWORD} — do NOT set in application.properties */
        Optional<String> password();

        @WithDefault("0")
        int database();

        @WithName("key-prefix")
        @WithDefault("bridge")
        String keyPrefix();

        /** 0 = no expiry. */
        @WithName("default-ttl-seconds")
        @WithDefault("86400")
        long defaultTtlSeconds();

        @WithName("use-tls")
        @WithDefault("false")
        boolean useTls();

        @WithName("connect-timeout")
        @WithDefault("PT5S")
        Duration connectTimeout();

        @WithName("socket-timeout")
        @WithDefault("PT5S")
        Duration socketTimeout();

        Pool pool();

        interface Pool {
            @WithName("max-total") @WithDefault("16") int maxTotal();
            @WithName("max-idle")  @WithDefault("8")  int maxIdle();
            @WithName("min-idle")  @WithDefault("2")  int minIdle();
        }
    }

    // =========================================================================
    // Parser / XPath
    // =========================================================================

    /**
     * Controls how the built-in {@link com.bridge.parser.XmlXPathMessageParser}
     * extracts index fields from incoming XML messages.
     *
     * <h3>Configuration reference</h3>
     * <pre>
     * # XPath expression used to derive the Redis primary key from the document.
     * # The extracted text value becomes the key suffix.
     * bridge.parser.xpath.primary-key-xpath = /Order/Header/OrderId
     *
     * # Named index fields — fieldName = XPath expression
     * bridge.parser.xpath.indexes.customerId = /Order/Header/CustomerId
     * bridge.parser.xpath.indexes.status     = /Order/Header/Status
     * bridge.parser.xpath.indexes.region     = /Order/Routing/Region
     *
     * # Optional namespace prefix→URI mappings (required when the XML uses namespaces)
     * bridge.parser.xpath.namespaces.ns0 = http://example.com/order/v1
     * bridge.parser.xpath.namespaces.ns1 = http://example.com/common/v1
     * </pre>
     */
    @ConfigMapping(prefix = "bridge.parser")
    public interface ParserConfig {

        XPathConfig xpath();

        interface XPathConfig {

            /**
             * XPath expression that resolves to the Redis primary key value.
             * Default extracts the root element's first child text node.
             */
            @WithName("primary-key-xpath")
            @WithDefault("//*[local-name()='id']")
            String primaryKeyXpath();

            /**
             * Map of  indexFieldName → XPath expression.
             * Each entry produces a Redis Set index entry for secondary-key searching.
             * Env-var form: {@code BRIDGE_PARSER_XPATH_INDEXES_CUSTOMERID=/Order/Header/CustomerId}
             */
            Map<String, String> indexes();

            /**
             * Optional XML namespace prefix → URI mappings.
             * Required when XPath expressions reference namespace-qualified element names.
             * Env-var form: {@code BRIDGE_PARSER_XPATH_NAMESPACES_NS0=http://example.com/v1}
             */
            Map<String, String> namespaces();
        }
    }

    // =========================================================================
    // Bridge
    // =========================================================================

    @ConfigMapping(prefix = "bridge")
    public interface BridgeConfig {

        @WithName("shutdown-timeout-seconds")
        @WithDefault("30")
        int shutdownTimeoutSeconds();

        @WithName("enable-metrics")
        @WithDefault("true")
        boolean enableMetrics();

        @WithName("metrics-port")
        @WithDefault("9090")
        int metricsPort();
    }
}
