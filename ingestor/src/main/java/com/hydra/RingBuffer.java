package com.hydra;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * A highly optimized, lock-free, single-producer single-consumer circular queue.
 * Utilizes pre-allocated object arrays, bitwise mask modulations, and lazy write cursors
 * to achieve microsecond transaction handoffs with zero heap garbage allocations.
 */
public class RingBuffer<T> {
    private final T[] buffer;
    private final int capacity;
    private final int mask;
    
    // Sequence cursors: tail for insertion, head for consuming
    private final AtomicLong tail = new AtomicLong(0); 
    private final AtomicLong head = new AtomicLong(0); 

    @SuppressWarnings("unchecked")
    public RingBuffer(int capacity, Supplier<T> factory) {
        // Enforce power-of-two size constraint to enable bitwise division optimizations
        if (Integer.bitCount(capacity) != 1) {
            throw new IllegalArgumentException("Ring buffer capacity must be a power of 2");
        }
        this.capacity = capacity;
        this.mask = capacity - 1;
        this.buffer = (T[]) new Object[capacity];
        
        // Pre-allocate all items inside the queue
        for (int i = 0; i < capacity; i++) {
            buffer[i] = factory.get();
        }
    }

    /**
     * Attempts to write a log item into the circular buffer.
     * Returns false if the buffer is full (backpressure application).
     */
    public boolean publish(String level, String message, String service, long timestamp) {
        long currentTail = tail.get();
        long currentHead = head.get();
        
        if (currentTail - currentHead >= capacity) {
            return false; // Buffer full (backpressure)
        }

        // Fast bitwise indexing: (currentTail % capacity) is replaced by (currentTail & mask)
        int index = (int) (currentTail & mask);
        LogEvent event = (LogEvent) buffer[index];
        
        // Mutate the event data in-place
        event.set(timestamp, level, message, service);
        
        // Store-store barrier write: publishes the event slot update atomically
        tail.lazySet(currentTail + 1); 
        return true;
    }

    /**
     * Drains events from the buffer into a batch array.
     */
    public int drain(LogEvent[] batchDest, int maxBatchSize) {
        long currentHead = head.get();
        long currentTail = tail.get();
        
        int available = (int) (currentTail - currentHead);
        if (available <= 0) return 0;

        int toDrain = Math.min(available, maxBatchSize);
        for (int i = 0; i < toDrain; i++) {
            int index = (int) ((currentHead + i) & mask);
            LogEvent src = (LogEvent) buffer[index];
            
            // Copy data over to destination flusher container
            batchDest[i].set(src.getTimestamp(), src.getLevel(), src.getMessage(), src.getService());
            src.clear(); // Reset circular slot for next write
        }

        // Atomically advance the head cursor
        head.lazySet(currentHead + toDrain); 
        return toDrain;
    }

    public int getAvailable() {
        return (int) (tail.get() - head.get());
    }
}
