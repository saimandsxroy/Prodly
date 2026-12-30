package com.cloudforge.controlplane.lease;

import com.cloudforge.controlplane.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RedisLeaseLuaTest extends AbstractIntegrationTest {

    @Autowired
    private RedisLeaseManager leaseManager;

    @Test
    void enforcesAtomicAcquireOwnerCheckedRenewAndOwnerCheckedRelease() {
        UUID nodeId = UUID.randomUUID();

        // Worker 1 acquires lease with fencing token 1
        assertTrue(leaseManager.acquireLease(nodeId, "worker-1", 1L, 5_000L));
        assertEquals("worker-1:1", leaseManager.getLeaseOwner(nodeId).orElseThrow());

        // Competing worker 2 cannot acquire while worker 1 holds lease
        assertFalse(leaseManager.acquireLease(nodeId, "worker-2", 2L, 5_000L));

        // Wrong owner or stale token cannot renew
        assertFalse(leaseManager.renewLease(nodeId, "worker-2", 1L, 5_000L));
        assertFalse(leaseManager.renewLease(nodeId, "worker-1", 99L, 5_000L));

        // Valid owner + token renews atomically
        assertTrue(leaseManager.renewLease(nodeId, "worker-1", 1L, 5_000L));

        // Wrong owner or stale token cannot release
        assertFalse(leaseManager.releaseLease(nodeId, "worker-2", 1L));
        assertFalse(leaseManager.releaseLease(nodeId, "worker-1", 2L));
        assertTrue(leaseManager.isLeaseHeldBy(nodeId, "worker-1", 1L));

        // Valid owner releases, allowing worker 2 to acquire with fencing token 2
        assertTrue(leaseManager.releaseLease(nodeId, "worker-1", 1L));
        assertTrue(leaseManager.getLeaseOwner(nodeId).isEmpty());
        assertTrue(leaseManager.acquireLease(nodeId, "worker-2", 2L, 5_000L));
        assertTrue(leaseManager.releaseLease(nodeId, "worker-2", 2L));
    }
}
