package com.bridge.parser;

import com.bridge.config.AppConfig.ParserConfig;
import com.bridge.model.ParsedMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.XMLConstants;
import javax.xml.namespace.NamespaceContext;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathExpression;
import javax.xml.xpath.XPathExpressionException;
import javax.xml.xpath.XPathFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Built-in {@link MessageParser} that parses XML payloads and extracts fields
 * using <b>configurable XPath expressions</b> defined in {@code application.properties}.
 *
 * <h2>Configuration</h2>
 * <pre>
 * # XPath to derive the Redis primary key value
 * bridge.parser.xpath.primary-key-xpath = /Order/Header/OrderId
 *
 * # Named secondary indexes — fieldName = XPath expression
 * bridge.parser.xpath.indexes.customerId = /Order/Header/CustomerId
 * bridge.parser.xpath.indexes.status     = /Order/Header/Status
 * bridge.parser.xpath.indexes.region     = /Order/Routing/Region
 *
 * # Optional namespace prefix → URI bindings (required for namespace-qualified XPaths)
 * bridge.parser.xpath.namespaces.ns0 = http://example.com/order/v1
 * </pre>
 *
 * <h2>Thread safety</h2>
 * {@link DocumentBuilder} and {@link XPath} instances are <em>not</em> thread-safe,
 * so they are created per-parse via {@link ThreadLocal}. Compiled
 * {@link XPathExpression} objects are cached in a {@link ConcurrentHashMap}
 * because expression compilation is expensive.
 *
 * <h2>Security</h2>
 * XXE (XML External Entity) processing is disabled by default via
 * {@link XMLConstants#FEATURE_SECURE_PROCESSING}.
 */
public final class XmlXPathMessageParser implements MessageParser {

    private static final Logger log = LoggerFactory.getLogger(XmlXPathMessageParser.class);

    private final ParserConfig config;

    /** Thread-local DocumentBuilder — not thread-safe, so one per thread. */
    private final ThreadLocal<DocumentBuilder> docBuilderLocal;

    /** Thread-local XPath evaluator — not thread-safe, so one per thread. */
    private final ThreadLocal<XPath> xpathLocal;

    /** Compiled XPath cache — safe to share across threads (read-only after compile). */
    private final ConcurrentHashMap<String, XPathExpression> expressionCache =
            new ConcurrentHashMap<>();

    public XmlXPathMessageParser(ParserConfig config) {
        this.config = config;

        // Initialise thread-local factories
        this.docBuilderLocal = ThreadLocal.withInitial(() -> {
            try {
                DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
                // --- XXE hardening ---
                factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
                factory.setFeature(
                        "http://apache.org/xml/features/disallow-doctype-decl", true);
                factory.setFeature(
                        "http://xml.org/sax/features/external-general-entities", false);
                factory.setFeature(
                        "http://xml.org/sax/features/external-parameter-entities", false);
                factory.setExpandEntityReferences(false);
                factory.setNamespaceAware(true);
                return factory.newDocumentBuilder();
            } catch (Exception e) {
                throw new IllegalStateException("Failed to create DocumentBuilder", e);
            }
        });

        this.xpathLocal = ThreadLocal.withInitial(() -> {
            XPath xpath = XPathFactory.newInstance().newXPath();
            Map<String, String> namespaces = config.xpath().namespaces();
            if (!namespaces.isEmpty()) {
                xpath.setNamespaceContext(new MapNamespaceContext(namespaces));
                log.debug("XPath namespace context registered: {}", namespaces);
            }
            return xpath;
        });

        // Eagerly validate all configured XPath expressions at startup
        validateXPaths();
    }

    // -------------------------------------------------------------------------
    // MessageParser contract
    // -------------------------------------------------------------------------

    @Override
    public String name() {
        return "xml-xpath-parser";
    }

    @Override
    public int order() {
        return Integer.MAX_VALUE; // always last — custom parsers take precedence
    }

    @Override
    public boolean supports(String topic, String key, String value) {
        return true; // handles all topics; custom parsers can override for specific topics
    }

    @Override
    public Optional<ParsedMessage> parse(String topic, String key, String value) {
        // Encode the String value to bytes once — used both for XML parsing and Redis storage
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        try {
            // 1. Parse XML
            org.w3c.dom.Document doc = docBuilderLocal.get()
                    .parse(new ByteArrayInputStream(valueBytes));
            doc.getDocumentElement().normalize();

            // 2. Resolve primary key
            String primaryKey = resolvePrimaryKey(doc, key);

            // 3. Evaluate index XPaths
            Map<String, String> indexFields = evaluateIndexes(doc);

            // 4. Diagnostic metadata (logged only, not stored in Redis)
            Map<String, String> metadata = Map.of(
                    "topic",        topic,
                    "primaryKey",   primaryKey,
                    "indexCount",   String.valueOf(indexFields.size()),
                    "payloadBytes", String.valueOf(valueBytes.length)
            );

            log.debug("Parsed XML record — key={} indexes={}", primaryKey, indexFields.keySet());

            return Optional.of(
                    ParsedMessage.builder(primaryKey, valueBytes)
                            .indexFields(indexFields)
                            .metadata(metadata)
                            .build()
            );

        } catch (Exception e) {
            log.error("Failed to parse XML from topic=[{}]: {}", topic, e.getMessage(), e);
            return Optional.empty();
        }
    }

    // -------------------------------------------------------------------------
    // Primary key resolution
    // -------------------------------------------------------------------------

    /**
     * Resolves the Redis primary-key suffix using (in priority order):
     * <ol>
     *   <li>Result of {@code bridge.parser.xpath.primary-key-xpath} evaluated against the document</li>
     *   <li>The Kafka record key string (when non-null and non-blank)</li>
     *   <li>A generated UUID (last resort — warns)</li>
     * </ol>
     */
    private String resolvePrimaryKey(org.w3c.dom.Document doc, String key) {
        String xpathExpr = config.xpath().primaryKeyXpath();

        try {
            String xpathValue = evaluateXPath(xpathExpr, doc);
            if (xpathValue != null && !xpathValue.isBlank()) {
                return xpathValue.trim();
            }
        } catch (Exception e) {
            log.warn("Primary-key XPath [{}] evaluation failed: {}", xpathExpr, e.getMessage());
        }

        if (key != null && !key.isBlank()) {
            log.debug("Primary-key XPath returned empty — using Kafka record key: {}", key);
            return key.trim();
        }

        String uuid = UUID.randomUUID().toString();
        log.warn("Primary-key XPath returned empty and record has no Kafka key — generated UUID: {}", uuid);
        return uuid;
    }

    // -------------------------------------------------------------------------
    // Index extraction
    // -------------------------------------------------------------------------

    /**
     * Evaluates every configured index XPath expression against the document.
     * Entries whose XPath returns blank/null are silently omitted.
     */
    private Map<String, String> evaluateIndexes(org.w3c.dom.Document doc) {
        Map<String, String> indexes = config.xpath().indexes();
        if (indexes.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<String, String> result = new HashMap<>(indexes.size());
        for (Map.Entry<String, String> entry : indexes.entrySet()) {
            String fieldName  = entry.getKey();
            String xpathExpr  = entry.getValue();
            try {
                String value = evaluateXPath(xpathExpr, doc);
                if (value != null && !value.isBlank()) {
                    result.put(fieldName, value.trim());
                } else {
                    log.debug("Index XPath [{}] for field [{}] returned empty — skipping index",
                            xpathExpr, fieldName);
                }
            } catch (XPathExpressionException e) {
                log.warn("Index XPath [{}] for field [{}] failed: {}",
                        xpathExpr, fieldName, e.getMessage());
            }
        }
        return Collections.unmodifiableMap(result);
    }

    // -------------------------------------------------------------------------
    // XPath evaluation
    // -------------------------------------------------------------------------

    private String evaluateXPath(String expression, org.w3c.dom.Document doc)
            throws XPathExpressionException {
        XPathExpression compiled = expressionCache.computeIfAbsent(expression, expr -> {
            try {
                return xpathLocal.get().compile(expr);
            } catch (XPathExpressionException e) {
                throw new IllegalArgumentException(
                        "Invalid XPath expression: " + expr, e);
            }
        });
        return (String) compiled.evaluate(doc, XPathConstants.STRING);
    }

    // -------------------------------------------------------------------------
    // Startup validation
    // -------------------------------------------------------------------------

    private void validateXPaths() {
        XPath validator = XPathFactory.newInstance().newXPath();
        int errors = 0;

        String pkXpath = config.xpath().primaryKeyXpath();
        try {
            validator.compile(pkXpath);
            log.info("XPath primary-key expression validated: {}", pkXpath);
        } catch (XPathExpressionException e) {
            log.error("Invalid primary-key XPath [{}]: {}", pkXpath, e.getMessage());
            errors++;
        }

        for (Map.Entry<String, String> entry : config.xpath().indexes().entrySet()) {
            try {
                validator.compile(entry.getValue());
                log.info("XPath index [{}] validated: {}", entry.getKey(), entry.getValue());
            } catch (XPathExpressionException e) {
                log.error("Invalid XPath for index [{}] expression [{}]: {}",
                        entry.getKey(), entry.getValue(), e.getMessage());
                errors++;
            }
        }

        if (errors > 0) {
            throw new IllegalStateException(
                    errors + " invalid XPath expression(s) found in configuration — " +
                    "fix before starting the bridge.");
        }
    }

    // =========================================================================
    // Namespace context helper
    // =========================================================================

    /**
     * Simple {@link NamespaceContext} backed by a {@link Map}.
     *
     * <p>Populated from {@code bridge.parser.xpath.namespaces.*} entries:
     * <pre>
     *   bridge.parser.xpath.namespaces.ord = http://example.com/order/v1
     *   bridge.parser.xpath.namespaces.cmn = http://example.com/common/v1
     * </pre>
     * Then use prefixes in XPath: {@code /ord:Order/cmn:Header/ord:OrderId}
     */
    private static final class MapNamespaceContext implements NamespaceContext {

        private final Map<String, String> prefixToUri;
        private final Map<String, String> uriToPrefix;

        MapNamespaceContext(Map<String, String> prefixToUri) {
            this.prefixToUri = Map.copyOf(prefixToUri);
            Map<String, String> reverse = new HashMap<>();
            prefixToUri.forEach((prefix, uri) -> reverse.put(uri, prefix));
            this.uriToPrefix = Collections.unmodifiableMap(reverse);
        }

        @Override
        public String getNamespaceURI(String prefix) {
            return prefixToUri.getOrDefault(prefix, XMLConstants.NULL_NS_URI);
        }

        @Override
        public String getPrefix(String namespaceURI) {
            return uriToPrefix.get(namespaceURI);
        }

        @Override
        public Iterator<String> getPrefixes(String namespaceURI) {
            String prefix = getPrefix(namespaceURI);
            return prefix != null
                    ? Collections.singleton(prefix).iterator()
                    : Collections.emptyIterator();
        }
    }
}
