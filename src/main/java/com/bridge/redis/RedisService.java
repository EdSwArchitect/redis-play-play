package com.bridge.redis;

import com.bridge.config.AppConfig.RedisConfig;
import com.bridge.model.ParsedMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.exceptions.JedisException;

import java.util.Map;

/**
 * Manages all Redis 7.2.x interactions.
 *
 * <h2>Storage layout</h2>
 * <pre>
 *   {prefix}:{primaryKey}                    → raw XML payload  (String / bytes)
 *   {prefix}:idx:{fieldName}:{fieldValue}    → Set of primaryKeys
 * </pre>
 *
 * <h2>Write strategy</h2>
 * All writes for a single {@link ParsedMessage} are sent in a single
 * <em>pipelined</em> batch (one network round-trip). This includes the primary
 * SET, its EXPIRE, and one SADD + EXPIRE per index field.
 *
 * <h2>Thread safety</h2>
 * {@link JedisPool} is thread-safe. Each call borrows a {@link Jedis} connection,
 * uses it, and returns it to the pool via try-with-resources.
 */
public final class RedisService implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RedisService.class);

    private final RedisConfig config;
    private final JedisPool pool;

    public RedisService(RedisConfig config) {
        this.config = config;
        this.pool   = buildPool(config);
        log.info("Redis pool initialised → {}:{}/{} tls={}",
                config.host(), config.port(), config.database(), config.useTls());
        healthCheck();
    }

    // -------------------------------------------------------------------------
    // Public API
    // -------------------------------------------------------------------------

    /**
     * Persist a {@link ParsedMessage} to Redis in a single pipelined batch.
     *
     * @throws RedisWriteException on any Jedis error
     */
    public void store(ParsedMessage message) {
        String fullKey = buildKey(message.primaryKey());
        long ttl = message.ttlSeconds()
                .orElse(config.defaultTtlSeconds());

        try (Jedis jedis = pool.getResource();
             Pipeline pipe = jedis.pipelined()) {

            // Primary payload
            pipe.set(fullKey.getBytes(), message.rawPayload());
            if (ttl > 0) {
                pipe.expire(fullKey, ttl);
            }

            // Secondary index entries
            for (Map.Entry<String, String> entry : message.indexFields().entrySet()) {
                String indexKey = buildIndexKey(entry.getKey(), entry.getValue());
                pipe.sadd(indexKey, message.primaryKey());
                if (ttl > 0) {
                    // TTL on the index matches the payload so stale entries expire together
                    pipe.expire(indexKey, ttl);
                }
            }

            pipe.sync();

            log.debug("Stored key=[{}] indexes={} ttl={}s",
                    fullKey, message.indexFields().size(), ttl > 0 ? ttl : "none");

        } catch (JedisException e) {
            throw new RedisWriteException("Redis write failed for key: " + fullKey, e);
        }
    }

    /** Liveness check used by k8s probes and the health endpoint. */
    public boolean isHealthy() {
        try (Jedis jedis = pool.getResource()) {
            return "PONG".equalsIgnoreCase(jedis.ping());
        } catch (Exception e) {
            log.warn("Redis health check failed", e);
            return false;
        }
    }

    @Override
    public void close() {
        if (!pool.isClosed()) {
            pool.close();
            log.info("Redis connection pool closed");
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private String buildKey(String primaryKey) {
        String prefix = config.keyPrefix();
        return prefix.isBlank() ? primaryKey : prefix + ":" + primaryKey;
    }

    private String buildIndexKey(String fieldName, String fieldValue) {
        return config.keyPrefix() + ":idx:" + fieldName + ":" + fieldValue;
    }

    private void healthCheck() {
        if (!isHealthy()) {
            throw new IllegalStateException(
                    "Cannot reach Redis at " + config.host() + ":" + config.port());
        }
        log.info("Redis health check passed");
    }

    private static JedisPool buildPool(RedisConfig cfg) {
        JedisPoolConfig pc = new JedisPoolConfig();
        pc.setMaxTotal(cfg.pool().maxTotal());
        pc.setMaxIdle(cfg.pool().maxIdle());
        pc.setMinIdle(cfg.pool().minIdle());
        pc.setTestOnBorrow(true);
        pc.setTestWhileIdle(true);
        pc.setBlockWhenExhausted(true);

        int connectMs = (int) cfg.connectTimeout().toMillis();
        int socketMs  = (int) cfg.socketTimeout().toMillis();

        if (cfg.password().isPresent()) {
            return new JedisPool(pc,
                    cfg.host(), cfg.port(),
                    connectMs, socketMs,
                    cfg.password().get(), cfg.database(), null,
                    cfg.useTls());
        }
        return new JedisPool(pc,
                cfg.host(), cfg.port(),
                connectMs, socketMs,
                null, cfg.database(), null,
                cfg.useTls());
    }
}
