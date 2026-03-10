package com.bridge.parser;

import com.bridge.config.AppConfig.ParserConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.List;
import java.util.ServiceLoader;

/**
 * Discovers all {@link MessageParser} implementations on the classpath via
 * {@link ServiceLoader} and routes each Kafka record to the first matching parser.
 *
 * <h2>Resolution order</h2>
 * <ol>
 *   <li>Parsers are sorted ascending by {@link MessageParser#order()}.</li>
 *   <li>The first parser whose {@link MessageParser#supports} returns {@code true} wins.</li>
 *   <li>If no custom parser matches, the built-in {@link XmlXPathMessageParser}
 *       is used (it always returns {@code true} from {@code supports}).</li>
 * </ol>
 *
 * <h2>Registering a custom parser</h2>
 * Add one line per implementation to:
 * <pre>
 *   META-INF/services/com.bridge.parser.MessageParser
 * </pre>
 */
public final class MessageParserRegistry {

    private static final Logger log = LoggerFactory.getLogger(MessageParserRegistry.class);

    /** All discovered parsers — the XmlXPathMessageParser is always the final entry. */
    private final List<MessageParser> parsers;

    private MessageParserRegistry(List<MessageParser> parsers) {
        this.parsers = parsers;
    }

    // -------------------------------------------------------------------------
    // Factory
    // -------------------------------------------------------------------------

    /**
     * Discover parsers via ServiceLoader and append the built-in XML parser as fallback.
     *
     * @param parserConfig configuration forwarded to {@link XmlXPathMessageParser}
     */
    public static MessageParserRegistry discover(ParserConfig parserConfig) {
        // Load custom parsers first
        List<MessageParser> custom = ServiceLoader.load(MessageParser.class)
                .stream()
                .map(ServiceLoader.Provider::get)
                .filter(p -> !(p instanceof XmlXPathMessageParser)) // avoid double registration
                .sorted(Comparator.comparingInt(MessageParser::order))
                .toList();

        custom.forEach(p ->
                log.info("Custom parser registered [order={}]: {}", p.order(), p.name()));

        // The built-in XML/XPath parser is always appended last
        XmlXPathMessageParser xmlParser = new XmlXPathMessageParser(parserConfig);
        log.info("Built-in parser registered [order={}]: {}", xmlParser.order(), xmlParser.name());

        List<MessageParser> all = new java.util.ArrayList<>(custom);
        all.add(xmlParser);

        return new MessageParserRegistry(List.copyOf(all));
    }

    // -------------------------------------------------------------------------
    // Resolution
    // -------------------------------------------------------------------------

    /**
     * Returns the first parser that supports the given Kafka record.
     * Always returns a non-null result (falls through to the XML parser).
     */
    public MessageParser resolve(String topic, String key, String value) {
        for (MessageParser parser : parsers) {
            try {
                if (parser.supports(topic, key, value)) {
                    return parser;
                }
            } catch (Exception e) {
                log.warn("Parser [{}] threw in supports() — skipping", parser.name(), e);
            }
        }
        // Should never reach here because XmlXPathMessageParser always returns true
        throw new IllegalStateException("No parser available — this should never happen");
    }

    public int size()                    { return parsers.size(); }
    public List<MessageParser> all()     { return parsers; }
}
