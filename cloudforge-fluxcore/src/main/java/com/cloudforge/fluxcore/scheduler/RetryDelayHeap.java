package com.cloudforge.fluxcore.scheduler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;
import java.util.random.RandomGenerator;

/**
 * Thread-safe indexed binary min-heap for delayed retries.
 *
 * <p>Entries are ordered by {@code nextExecuteAtEpochMillis} ascending. Ties are broken by
 * {@code priority} descending (higher numeric priority executes first), then FIFO insertion sequence.</p>
 */
public final class RetryDelayHeap {

    public record RetryEntry(
            String taskId,
            long nextExecuteAtEpochMillis,
            int priority,
            int attempt
    ) {
        public RetryEntry {
            if (taskId == null || taskId.isBlank()) {
                throw new IllegalArgumentException("taskId must not be null or blank");
            }
            if (attempt < 0) {
                throw new IllegalArgumentException("attempt must be >= 0, got: " + attempt);
            }
        }
    }

    private record HeapNode(RetryEntry entry, long sequence) implements Comparable<HeapNode> {
        @Override
        public int compareTo(HeapNode other) {
            int timeCmp = Long.compare(this.entry.nextExecuteAtEpochMillis(), other.entry.nextExecuteAtEpochMillis());
            if (timeCmp != 0) {
                return timeCmp;
            }
            int priorityCmp = Integer.compare(other.entry.priority(), this.entry.priority());
            if (priorityCmp != 0) {
                return priorityCmp;
            }
            return Long.compare(this.sequence, other.sequence);
        }
    }

    private static final int INITIAL_CAPACITY = 16;

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Integer> indexByTaskId = new HashMap<>();
    private HeapNode[] heap = new HeapNode[INITIAL_CAPACITY];
    private int size = 0;
    private long nextSequence = 0L;

    /**
     * Inserts or updates a retry entry in {@code O(log N)} time.
     * If {@code entry.taskId()} is already queued, its schedule is replaced in place.
     */
    public void offer(RetryEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        lock.lock();
        try {
            HeapNode node = new HeapNode(entry, nextSequence++);
            Integer existingIdx = indexByTaskId.get(entry.taskId());
            if (existingIdx != null) {
                int idx = existingIdx;
                HeapNode previous = heap[idx];
                heap[idx] = node;
                if (node.compareTo(previous) < 0) {
                    siftUp(idx);
                } else {
                    siftDown(idx);
                }
                return;
            }

            ensureCapacity(size + 1);
            int idx = size++;
            heap[idx] = node;
            indexByTaskId.put(entry.taskId(), idx);
            siftUp(idx);
        } finally {
            lock.unlock();
        }
    }

    public void offer(String taskId, long nextExecuteAtEpochMillis, int priority, int attempt) {
        offer(new RetryEntry(taskId, nextExecuteAtEpochMillis, priority, attempt));
    }

    /**
     * Schedules {@code taskId} using exponential backoff with bounded full jitter and returns
     * the computed {@code nextExecuteAtEpochMillis}.
     */
    public long offerWithBackoff(
            String taskId,
            int attempt,
            int priority,
            long nowEpochMillis,
            long baseDelayMs,
            long maxDelayMs) {
        return offerWithBackoff(
                taskId,
                attempt,
                priority,
                nowEpochMillis,
                baseDelayMs,
                maxDelayMs,
                ThreadLocalRandom.current());
    }

    public long offerWithBackoff(
            String taskId,
            int attempt,
            int priority,
            long nowEpochMillis,
            long baseDelayMs,
            long maxDelayMs,
            RandomGenerator random) {
        long jitteredDelay = computeExponentialBackoffWithFullJitter(attempt, baseDelayMs, maxDelayMs, random);
        long nextExecuteAt = nowEpochMillis + jitteredDelay;
        offer(new RetryEntry(taskId, nextExecuteAt, priority, attempt));
        return nextExecuteAt;
    }

    /**
     * Returns the earliest scheduled entry without removing it in {@code O(1)} time.
     */
    public Optional<RetryEntry> peek() {
        lock.lock();
        try {
            return size == 0 ? Optional.empty() : Optional.of(heap[0].entry());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes and returns the top entry in {@code O(log N)} time only if its execution timestamp
     * is less than or equal to {@code nowEpochMillis}.
     */
    public Optional<RetryEntry> pollReady(long nowEpochMillis) {
        lock.lock();
        try {
            if (size == 0) {
                return Optional.empty();
            }
            if (heap[0].entry().nextExecuteAtEpochMillis() > nowEpochMillis) {
                return Optional.empty();
            }
            return Optional.of(removeAt(0));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drains all entries whose {@code nextExecuteAtEpochMillis <= nowEpochMillis} in priority order.
     */
    public List<RetryEntry> drainReady(long nowEpochMillis) {
        lock.lock();
        try {
            List<RetryEntry> ready = new ArrayList<>();
            while (size > 0 && heap[0].entry().nextExecuteAtEpochMillis() <= nowEpochMillis) {
                ready.add(removeAt(0));
            }
            return List.copyOf(ready);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes {@code taskId} from the heap in {@code O(log N)} time if present.
     */
    public Optional<RetryEntry> remove(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("taskId must not be null or blank");
        }
        lock.lock();
        try {
            Integer idx = indexByTaskId.get(taskId);
            if (idx == null) {
                return Optional.empty();
            }
            return Optional.of(removeAt(idx));
        } finally {
            lock.unlock();
        }
    }

    public boolean contains(String taskId) {
        lock.lock();
        try {
            return taskId != null && indexByTaskId.containsKey(taskId);
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return size;
        } finally {
            lock.unlock();
        }
    }

    public boolean isEmpty() {
        return size() == 0;
    }

    public void clear() {
        lock.lock();
        try {
            Arrays.fill(heap, 0, size, null);
            size = 0;
            indexByTaskId.clear();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Computes exponential backoff {@code min(maxDelayMs, baseDelayMs * 2^attempt)} with bounded full jitter
     * uniformly distributed in {@code [0, cap]}.
     */
    public static long computeExponentialBackoffWithFullJitter(int attempt, long baseDelayMs, long maxDelayMs) {
        return computeExponentialBackoffWithFullJitter(attempt, baseDelayMs, maxDelayMs, ThreadLocalRandom.current());
    }

    public static long computeExponentialBackoffWithFullJitter(
            int attempt,
            long baseDelayMs,
            long maxDelayMs,
            RandomGenerator random) {
        Objects.requireNonNull(random, "random must not be null");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be >= 0, got: " + attempt);
        }
        if (baseDelayMs < 0) {
            throw new IllegalArgumentException("baseDelayMs must be >= 0, got: " + baseDelayMs);
        }
        if (maxDelayMs < baseDelayMs) {
            throw new IllegalArgumentException("maxDelayMs must be >= baseDelayMs");
        }

        long cap = computeExponentialCap(attempt, baseDelayMs, maxDelayMs);
        if (cap == 0L) {
            return 0L;
        }
        if (cap == Long.MAX_VALUE) {
            return random.nextLong(Long.MAX_VALUE);
        }
        return random.nextLong(cap + 1L);
    }

    static long computeExponentialCap(int attempt, long baseDelayMs, long maxDelayMs) {
        long exponential = baseDelayMs;
        for (int i = 0; i < attempt; i++) {
            if (exponential >= maxDelayMs || exponential > maxDelayMs / 2L) {
                return maxDelayMs;
            }
            exponential *= 2L;
        }
        return Math.min(maxDelayMs, exponential);
    }

    private RetryEntry removeAt(int idx) {
        RetryEntry removed = heap[idx].entry();
        indexByTaskId.remove(removed.taskId());

        int lastIdx = --size;
        if (idx != lastIdx) {
            HeapNode moved = heap[lastIdx];
            heap[lastIdx] = null;
            heap[idx] = moved;
            indexByTaskId.put(moved.entry().taskId(), idx);

            int afterUp = siftUp(idx);
            siftDown(afterUp);
        } else {
            heap[lastIdx] = null;
        }
        return removed;
    }

    private int siftUp(int idx) {
        int current = idx;
        HeapNode target = heap[current];
        while (current > 0) {
            int parentIdx = (current - 1) >>> 1;
            HeapNode parent = heap[parentIdx];
            if (target.compareTo(parent) >= 0) {
                break;
            }
            heap[current] = parent;
            indexByTaskId.put(parent.entry().taskId(), current);
            current = parentIdx;
        }
        heap[current] = target;
        indexByTaskId.put(target.entry().taskId(), current);
        return current;
    }

    private void siftDown(int idx) {
        int current = idx;
        HeapNode target = heap[current];
        int half = size >>> 1;
        while (current < half) {
            int childIdx = (current << 1) + 1;
            HeapNode smallestChild = heap[childIdx];
            int rightIdx = childIdx + 1;
            if (rightIdx < size && heap[rightIdx].compareTo(smallestChild) < 0) {
                childIdx = rightIdx;
                smallestChild = heap[rightIdx];
            }
            if (target.compareTo(smallestChild) <= 0) {
                break;
            }
            heap[current] = smallestChild;
            indexByTaskId.put(smallestChild.entry().taskId(), current);
            current = childIdx;
        }
        heap[current] = target;
        indexByTaskId.put(target.entry().taskId(), current);
    }

    private void ensureCapacity(int minCapacity) {
        if (minCapacity <= heap.length) {
            return;
        }
        int newCapacity = Math.max(minCapacity, heap.length + (heap.length >>> 1));
        heap = Arrays.copyOf(heap, newCapacity);
    }
}
