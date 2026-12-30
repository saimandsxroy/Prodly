package com.cloudforge.fluxcore.scheduler;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetryDelayHeapTest {

    @Test
    void ordersByTimestampThenDescendingPriorityThenFifo() {
        RetryDelayHeap heap = new RetryDelayHeap();
        heap.offer("low-later", 2000L, 10, 1);
        heap.offer("tie-low-prio", 1000L, 1, 1);
        heap.offer("tie-high-prio-first", 1000L, 10, 1);
        heap.offer("tie-high-prio-second", 1000L, 10, 1);
        heap.offer("earliest", 500L, 0, 0);

        assertEquals(5, heap.size());
        assertEquals("earliest", heap.peek().orElseThrow().taskId());
        assertTrue(heap.pollReady(499L).isEmpty());

        List<String> drainedAt1000 = heap.drainReady(1000L).stream()
                .map(RetryDelayHeap.RetryEntry::taskId)
                .toList();
        assertEquals(List.of("earliest", "tie-high-prio-first", "tie-high-prio-second", "tie-low-prio"), drainedAt1000);

        assertEquals(1, heap.size());
        assertEquals("low-later", heap.pollReady(2000L).orElseThrow().taskId());
        assertTrue(heap.isEmpty());
    }

    @Test
    void indexedUpdateAndRemovalMaintainHeapInvariant() {
        RetryDelayHeap heap = new RetryDelayHeap();
        heap.offer("task-a", 3000L, 1, 1);
        heap.offer("task-b", 2000L, 1, 1);
        heap.offer("task-c", 4000L, 1, 1);

        // Reschedule task-c earlier than task-b
        heap.offer("task-c", 1000L, 5, 2);
        assertEquals(3, heap.size());
        assertEquals("task-c", heap.peek().orElseThrow().taskId());

        assertTrue(heap.remove("task-b").isPresent());
        assertFalse(heap.contains("task-b"));
        assertEquals(2, heap.size());

        assertEquals("task-c", heap.pollReady(5000L).orElseThrow().taskId());
        assertEquals("task-a", heap.pollReady(5000L).orElseThrow().taskId());
    }

    @Test
    void exponentialBackoffWithBoundedFullJitterNeverExceedsCapOrOverflows() {
        Random rng = new Random(42L);
        long base = 100L;
        long max = 5_000L;

        assertEquals(100L, RetryDelayHeap.computeExponentialCap(0, base, max));
        assertEquals(200L, RetryDelayHeap.computeExponentialCap(1, base, max));
        assertEquals(400L, RetryDelayHeap.computeExponentialCap(2, base, max));
        assertEquals(5_000L, RetryDelayHeap.computeExponentialCap(10, base, max));
        assertEquals(5_000L, RetryDelayHeap.computeExponentialCap(1_000, base, max));

        for (int attempt = 0; attempt <= 12; attempt++) {
            long cap = RetryDelayHeap.computeExponentialCap(attempt, base, max);
            for (int sample = 0; sample < 100; sample++) {
                long delay = RetryDelayHeap.computeExponentialBackoffWithFullJitter(attempt, base, max, rng);
                assertTrue(delay >= 0L && delay <= cap, "Delay out of bounds: " + delay + " for cap " + cap);
            }
        }

        RetryDelayHeap heap = new RetryDelayHeap();
        long scheduled = heap.offerWithBackoff("job-1", 3, 5, 10_000L, 250L, 2_000L, new Random(7L));
        assertTrue(scheduled >= 10_000L && scheduled <= 12_000L);
        assertEquals(scheduled, heap.peek().orElseThrow().nextExecuteAtEpochMillis());
    }

    @Test
    void validatesInputs() {
        assertThrows(IllegalArgumentException.class,
                () -> RetryDelayHeap.computeExponentialBackoffWithFullJitter(-1, 100L, 1000L));
        assertThrows(IllegalArgumentException.class,
                () -> RetryDelayHeap.computeExponentialBackoffWithFullJitter(0, 2000L, 1000L));
    }
}
