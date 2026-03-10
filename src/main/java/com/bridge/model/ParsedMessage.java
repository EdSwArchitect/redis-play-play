package com.bridge.model;

import java.util.Collections;
import java.util.Map;
import java.util.OptionalLong;

/**
 * The result of running a {@link com.bridge.parser.MessageParser} over a Kafka record.
 *
 * <h2>Redis storage layout</h2>
 * <pre>
 * SET  {keyPrefix}:{primaryKey}                 {rawPayload}   [EX ttlSeconds]
 *
 * For each index entry (fieldName → fieldValue):
 *   SADD {keyPrefix}:idx:{fieldName}:{fieldValue}   {primaryKey}
 *   EXPIRE …                                        {ttlSeconds}
 * </pre>
 *
 * Secondary-key lookup example:
 * <pre>
 *   SMEMBERS bridge:idx:customerId:CUST-42
 *   → ["order:ORD-1001", "order:ORD-1002"]
 *
 *   GET bridge:order:ORD-1001
 *   → {raw XML payload}
 * </pre>
 *
 * @param primaryKey   Redis key suffix (e.g. {@code "order:ORD-1001"})
 * @param rawPayload   bytes to store as the Redis value (the original XML)
 * @param indexFields  fieldName → extracted value pairs for secondary indexes
 * @param ttlSeconds   optional TTL override; empty = use global config default
 * @param metadata     diagnostic info logged per record (not persisted to Redis)
 */
public record ParsedMessage(
        String primaryKey,
        byte[] rawPayload,
        Map<String, String> indexFields,
        OptionalLong ttlSeconds,
        Map<String, String> metadata
) {

    /** Convenience factory — no index fields, no TTL override. */
    public static ParsedMessage of(String primaryKey, byte[] rawPayload) {
        return new ParsedMessage(
                primaryKey, rawPayload,
                Collections.emptyMap(), OptionalLong.empty(), Collections.emptyMap());
    }

    public static Builder builder(String primaryKey, byte[] rawPayload) {
        return new Builder(primaryKey, rawPayload);
    }

    // -------------------------------------------------------------------------

    public static final class Builder {

        private final String primaryKey;
        private final byte[] rawPayload;
        private Map<String, String> indexFields = Collections.emptyMap();
        private OptionalLong ttlSeconds          = OptionalLong.empty();
        private Map<String, String> metadata     = Collections.emptyMap();

        private Builder(String primaryKey, byte[] rawPayload) {
            this.primaryKey = primaryKey;
            this.rawPayload = rawPayload;
        }

        public Builder indexFields(Map<String, String> indexFields) {
            this.indexFields = Map.copyOf(indexFields);
            return this;
        }

        public Builder ttlSeconds(long ttl) {
            this.ttlSeconds = OptionalLong.of(ttl);
            return this;
        }

        public Builder metadata(Map<String, String> metadata) {
            this.metadata = Map.copyOf(metadata);
            return this;
        }

        public ParsedMessage build() {
            return new ParsedMessage(primaryKey, rawPayload, indexFields, ttlSeconds, metadata);
        }
    }
}
