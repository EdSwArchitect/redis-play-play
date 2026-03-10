# kafka-redis-bridge

A production-ready Java 17 service that reads XML messages from a Kafka topic,
stores the raw payload in **Redis 7.2**, and builds secondary search indexes by
evaluating **configurable XPath expressions** against each document.

---

## Architecture

```
Kafka topic (XML messages)
        │
        ▼
KafkaConsumerService          daemon thread, at-least-once delivery
        │
        ▼
MessageParserRegistry         ServiceLoader discovery
        │
        ├── YourCustomParser  ← optional, topic-specific override
        └── XmlXPathMessageParser  ← built-in default (all topics)
              │  evaluates configurable XPath expressions
              ▼
        ParsedMessage  (primaryKey + indexFields + rawPayload)
              │
              ▼
        RedisService   pipelined write
              ├── SET  bridge:<primaryKey>          raw XML bytes
              └── SADD bridge:idx:<field>:<value>   primaryKey   (per index)
```

---

## Quick start

```bash
mvn package -DskipTests
java -jar target/kafka-redis-bridge-1.0.0.jar
```

Needs Kafka on `localhost:9092` and Redis on `localhost:6379`.

---

## XPath configuration

All XPath settings live under `bridge.parser.xpath.*` and can be overridden
at any level — file, system property, or environment variable.

### application.properties

```properties
# Primary key — text value returned by this expression becomes the Redis key suffix
bridge.parser.xpath.primary-key-xpath=/Order/Header/OrderId

# Index fields — one entry per searchable field
bridge.parser.xpath.indexes.customerId=/Order/Header/CustomerId
bridge.parser.xpath.indexes.status=/Order/Header/Status
bridge.parser.xpath.indexes.region=/Order/Routing/Region

# Namespace bindings (only needed when using namespace-qualified XPaths)
# bridge.parser.xpath.namespaces.ord=http://example.com/order/v1
```

### Kubernetes (ConfigMap)

```yaml
BRIDGE_PARSER_XPATH_PRIMARY_KEY_XPATH: "/Order/Header/OrderId"
BRIDGE_PARSER_XPATH_INDEXES_CUSTOMERID: "/Order/Header/CustomerId"
BRIDGE_PARSER_XPATH_INDEXES_STATUS: "/Order/Header/Status"
```

SmallRye Config maps `bridge.parser.xpath.indexes.customerId`
↔ `BRIDGE_PARSER_XPATH_INDEXES_CUSTOMERID` automatically.

### Redis layout

For an Order message with `OrderId=ORD-1001`, `CustomerId=CUST-42`, `Status=PLACED`:

```
SET  bridge:ORD-1001                   {raw XML}
SADD bridge:idx:customerId:CUST-42     ORD-1001
SADD bridge:idx:status:PLACED          ORD-1001
SADD bridge:idx:region:EU-WEST         ORD-1001
```

**Lookup examples:**

```bash
# Find all orders for a customer
SMEMBERS bridge:idx:customerId:CUST-42

# Fetch the raw XML
GET bridge:ORD-1001
```

### Namespace-qualified XML

```properties
bridge.parser.xpath.namespaces.ord=http://example.com/order/v1
bridge.parser.xpath.primary-key-xpath=/ord:Order/ord:Header/ord:OrderId
bridge.parser.xpath.indexes.customerId=/ord:Order/ord:Header/ord:CustomerId
```

---

## Custom parser hook

To override parsing for specific topics, implement `MessageParser`:

```java
public class MyTopicParser implements MessageParser {

    @Override public String name()  { return "my-topic-parser"; }
    @Override public int    order() { return 10; }  // runs before the XML parser

    @Override
    public boolean supports(String topic, byte[] key, byte[] value) {
        return "my-special-topic".equals(topic);
    }

    @Override
    public Optional<ParsedMessage> parse(String topic, byte[] key, byte[] value) {
        // custom logic …
        return Optional.of(
            ParsedMessage.builder("myKey", value)
                .indexFields(Map.of("field1", "value1"))
                .build()
        );
    }
}
```

Register in `META-INF/services/com.bridge.parser.MessageParser`:
```
com.example.MyTopicParser
```

---

## Configuration reference

| Property | Env Var | Default | Description |
|---|---|---|---|
| `bridge.kafka.bootstrap-servers` | `BRIDGE_KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker list |
| `bridge.kafka.topic` | `BRIDGE_KAFKA_TOPIC` | `bridge-input` | Source topic |
| `bridge.kafka.group-id` | `BRIDGE_KAFKA_GROUP_ID` | `kafka-redis-bridge` | Consumer group |
| `bridge.kafka.security-protocol` | `BRIDGE_KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Auth mode |
| `bridge.kafka.sasl-mechanism` | `BRIDGE_KAFKA_SASL_MECHANISM` | _(none)_ | e.g. `PLAIN` |
| `bridge.kafka.sasl-jaas-config` | `BRIDGE_KAFKA_SASL_JAAS_CONFIG` | _(none)_ | JAAS string |
| `bridge.redis.host` | `BRIDGE_REDIS_HOST` | `localhost` | Redis host |
| `bridge.redis.port` | `BRIDGE_REDIS_PORT` | `6379` | Redis port |
| `bridge.redis.password` | `BRIDGE_REDIS_PASSWORD` | _(none)_ | Redis auth |
| `bridge.redis.key-prefix` | `BRIDGE_REDIS_KEY_PREFIX` | `bridge` | Key namespace |
| `bridge.redis.default-ttl-seconds` | `BRIDGE_REDIS_DEFAULT_TTL_SECONDS` | `86400` | 0 = no expiry |
| `bridge.parser.xpath.primary-key-xpath` | `BRIDGE_PARSER_XPATH_PRIMARY_KEY_XPATH` | `//*[local-name()='id']` | Primary key XPath |
| `bridge.parser.xpath.indexes.*` | `BRIDGE_PARSER_XPATH_INDEXES_*` | _(none)_ | Index XPaths |
| `bridge.parser.xpath.namespaces.*` | `BRIDGE_PARSER_XPATH_NAMESPACES_*` | _(none)_ | NS bindings |

---

## Kubernetes deployment

```bash
# Update image reference in k8s/deployment.yaml, then:
kubectl apply -f k8s/deployment.yaml
kubectl rollout status deployment/kafka-redis-bridge -n platform
```

Key k8s features: rolling updates, topology spread constraints,
PodDisruptionBudget, Prometheus scrape annotations, read-only root filesystem,
non-root distroless image, 40 s graceful shutdown window.

---

## Delivery guarantee

**At-least-once.** Offsets commit only after all records in the poll batch are
written to Redis. A Redis write failure aborts the batch (no commit), and k8s
restarts the pod, which replays from the last committed offset.
