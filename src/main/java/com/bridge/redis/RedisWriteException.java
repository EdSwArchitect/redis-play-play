package com.bridge.redis;

public class RedisWriteException extends RuntimeException {
    public RedisWriteException(String message, Throwable cause) {
        super(message, cause);
    }
}
