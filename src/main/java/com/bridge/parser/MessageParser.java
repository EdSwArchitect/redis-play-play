package com.bridge.parser;

import com.bridge.model.ParsedMessage;

import java.util.Optional;

/**
 * <b>Primary extension hook.</b>  Implement this interface to control how a Kafka
 * record is transformed into a {@link ParsedMessage} before it is written to Redis.
 *
 * <h2>Built-in implementation</h2>
 * {@link XmlXPathMessageParser} is registered by default and handles all topics.
 * It derives the Redis primary key and secondary-index fields by evaluating
 * configurable XPath expressions against the XML payload.
 *
 * <h2>Custom implementations (ServiceLoader)</h2>
 * <ol>
 *   <li>Implement this interface in your own JAR.</li>
 *   <li>Register it in {@code META-INF/services/com.bridge.parser.MessageParser}.</li>
 *   <li>Set a low {@link #order()} value so it runs before the built-in parser.</li>
 *   <li>Add your JAR to the classpath — the {@link MessageParserRegistry} picks it up.</li>
 * </ol>
 *
 * <h2>Contract</h2>
 * <ul>
 *   <li>Implementations <b>must</b> be thread-safe.</li>
 *   <li>{@link #supports} is called first; {@link #parse} only when it returns {@code true}.</li>
 *   <li>Returning {@link Optional#empty()} from {@link #parse} skips the record
 *       (nothing written to Redis) and logs a warning.</li>
 * </ul>
 */
public interface MessageParser {

    /** Human-readable name used in logs and metrics tags. */
    String name();

    /**
     * Evaluation order — lower values are tried first. Default: {@code 100}.
     * The built-in {@link XmlXPathMessageParser} uses {@code Integer.MAX_VALUE}
     * so custom parsers always take precedence.
     */
    default int order() {
        return 100;
    }

    /**
     * Returns {@code true} when this parser can handle the given Kafka record.
     *
     * @param topic  Kafka topic name
     * @param key    record key as a String (may be {@code null})
     * @param value  record value as a String (never {@code null} or blank)
     */
    boolean supports(String topic, String key, String value);

    /**
     * Parse the record and return a {@link ParsedMessage}, or {@link Optional#empty()}
     * to skip it.
     *
     * @param topic  Kafka topic name
     * @param key    record key as a String (may be {@code null})
     * @param value  record value as a String (never {@code null} or blank)
     */
    Optional<ParsedMessage> parse(String topic, String key, String value);
}
