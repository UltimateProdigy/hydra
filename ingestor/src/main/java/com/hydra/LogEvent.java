package com.hydra;

/**
 * A mutable, pre-allocated log entity.
 * Reused in-place inside the Ring Buffer to avoid JVM Heap object allocations.
 */
public class LogEvent {
    private long timestamp;
    private String level;
    private String message;
    private String service;

    public void set(long timestamp, String level, String message, String service) {
        this.timestamp = timestamp;
        this.level = level;
        this.message = message;
        this.service = service;
    }

    public void clear() {
        this.timestamp = 0;
        this.level = null;
        this.message = null;
        this.service = null;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getLevel() {
        return level;
    }

    public String getMessage() {
        return message;
    }

    public String getService() {
        return service;
    }

    @Override
    public String toString() {
        return String.format("[%d] %s | %s -> %s", timestamp, level, service, message);
    }
}
