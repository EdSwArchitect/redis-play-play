package com.bridge.parser;

import com.bridge.config.AppConfig;
import com.bridge.model.ParsedMessage;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class XmlXPathMessageParserTest {

    private static final String SAMPLE_XML = """
            <?xml version="1.0" encoding="UTF-8"?>
            <Order>
              <Header>
                <OrderId>ORD-1001</OrderId>
                <CustomerId>CUST-42</CustomerId>
                <Status>PLACED</Status>
              </Header>
              <Routing>
                <Region>EU-WEST</Region>
              </Routing>
            </Order>
            """;

    private AppConfig.ParserConfig parserConfig;

    @BeforeEach
    void setUp() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .withDefaultValue("bridge.parser.xpath.primary-key-xpath", "/Order/Header/OrderId")
                .withDefaultValue("bridge.parser.xpath.indexes.customerId", "/Order/Header/CustomerId")
                .withDefaultValue("bridge.parser.xpath.indexes.status",     "/Order/Header/Status")
                .withDefaultValue("bridge.parser.xpath.indexes.region",     "/Order/Routing/Region")
                .withMapping(AppConfig.ParserConfig.class)
                .build();
        parserConfig = config.getConfigMapping(AppConfig.ParserConfig.class);
    }

    @Test
    void parsesXmlAndExtractsPrimaryKey() {
        XmlXPathMessageParser parser = new XmlXPathMessageParser(parserConfig);

        Optional<ParsedMessage> result = parser.parse("orders", null, SAMPLE_XML);

        assertThat(result).isPresent();
        assertThat(result.get().primaryKey()).isEqualTo("ORD-1001");
    }

    @Test
    void extractsAllConfiguredIndexFields() {
        XmlXPathMessageParser parser = new XmlXPathMessageParser(parserConfig);

        ParsedMessage msg = parser.parse("orders", null, SAMPLE_XML).orElseThrow();

        assertThat(msg.indexFields()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "customerId", "CUST-42",
                "status",     "PLACED",
                "region",     "EU-WEST"
        ));
    }

    @Test
    void fallsBackToKafkaKeyWhenXpathReturnsEmpty() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .withDefaultValue("bridge.parser.xpath.primary-key-xpath", "/Order/Header/NonExistent")
                .withMapping(AppConfig.ParserConfig.class)
                .build();
        AppConfig.ParserConfig cfg = config.getConfigMapping(AppConfig.ParserConfig.class);

        XmlXPathMessageParser parser = new XmlXPathMessageParser(cfg);

        ParsedMessage msg = parser.parse("orders", "kafka-key-123", SAMPLE_XML).orElseThrow();

        assertThat(msg.primaryKey()).isEqualTo("kafka-key-123");
    }

    @Test
    void returnsEmptyForInvalidXml() {
        XmlXPathMessageParser parser = new XmlXPathMessageParser(parserConfig);

        Optional<ParsedMessage> result = parser.parse("orders", null, "not valid xml <<<");

        assertThat(result).isEmpty();
    }

    @Test
    void skipsIndexFieldWhenXpathMatchesNothing() {
        String partialXml = """
                <?xml version="1.0"?>
                <Order>
                  <Header>
                    <OrderId>ORD-2000</OrderId>
                    <CustomerId>CUST-99</CustomerId>
                  </Header>
                </Order>
                """;

        XmlXPathMessageParser parser = new XmlXPathMessageParser(parserConfig);

        ParsedMessage msg = parser.parse("orders", null, partialXml).orElseThrow();

        assertThat(msg.indexFields()).containsKey("customerId");
        assertThat(msg.indexFields()).doesNotContainKey("status");
        assertThat(msg.indexFields()).doesNotContainKey("region");
    }

    @Test
    void rejectsInvalidXpathExpressionAtStartup() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .withDefaultValue("bridge.parser.xpath.primary-key-xpath", ":::invalid:::")
                .withMapping(AppConfig.ParserConfig.class)
                .build();
        AppConfig.ParserConfig cfg = config.getConfigMapping(AppConfig.ParserConfig.class);

        assertThatThrownBy(() -> new XmlXPathMessageParser(cfg))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("invalid XPath");
    }

    @Test
    void supportsAllTopics() {
        XmlXPathMessageParser parser = new XmlXPathMessageParser(parserConfig);

        assertThat(parser.supports("any-topic",     null, SAMPLE_XML)).isTrue();
        assertThat(parser.supports("orders",        null, SAMPLE_XML)).isTrue();
        assertThat(parser.supports("other-service", null, SAMPLE_XML)).isTrue();
    }

    @Test
    void rawPayloadStoredAsUtf8EncodedBytes() {
        XmlXPathMessageParser parser = new XmlXPathMessageParser(parserConfig);

        ParsedMessage msg = parser.parse("orders", null, SAMPLE_XML).orElseThrow();

        // rawPayload must be the UTF-8 encoding of the String value
        assertThat(msg.rawPayload())
                .isEqualTo(SAMPLE_XML.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void nullKeyFallsBackToUuid() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
                .withDefaultValue("bridge.parser.xpath.primary-key-xpath", "/Order/Header/NonExistent")
                .withMapping(AppConfig.ParserConfig.class)
                .build();
        AppConfig.ParserConfig cfg = config.getConfigMapping(AppConfig.ParserConfig.class);

        XmlXPathMessageParser parser = new XmlXPathMessageParser(cfg);

        ParsedMessage msg = parser.parse("orders", null, SAMPLE_XML).orElseThrow();

        // Should be a UUID — 36 chars with hyphens
        assertThat(msg.primaryKey()).matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    }
}
