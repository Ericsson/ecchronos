/*
 * Copyright 2024 Telefonaktiebolaget LM Ericsson
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair;

import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.LockCollection;
import com.ericsson.bss.cassandra.ecchronos.core.locks.LockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairLockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResource;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.LockException;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.LockClientSaturationException;
import com.ericsson.bss.cassandra.ecchronos.utils.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of {@link RepairLockFactory} that acquires distributed locks
 * for repair resources with configurable concurrency per resource.
 */
public class RepairLockFactoryImpl implements RepairLockFactory
{
    private static final Logger LOG = LoggerFactory.getLogger(RepairLockFactoryImpl.class);
    private static final int MIN_LOCKS_PER_RESOURCE = 1;
    private static final int DEFAULT_LOCKS_PER_RESOURCE = 3;
    private static final AtomicInteger CONFIGURED_LOCKS_PER_RESOURCE = new AtomicInteger(DEFAULT_LOCKS_PER_RESOURCE);
    private static final AtomicInteger LOCK_COUNTER = new AtomicInteger(0);
    // Entries accumulate for each unique resource name seen (typically <20 for a few DCs × slots).
    // Not bounded, but growth is negligible (~100 bytes per entry).
    private static final ConcurrentHashMap<String, Semaphore> LOCAL_GATES = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<RepairResource, Semaphore> RESOURCE_GATES = new ConcurrentHashMap<>();

    /**
     * Default constructor.
     */
    public RepairLockFactoryImpl()
    {
        // Default constructor
    }

    /**
     * Reset local gates. Intended for testing only.
     */
    @VisibleForTesting
    static void resetLocalGates()
    {
        LOCAL_GATES.clear();
        RESOURCE_GATES.clear();
    }

    /**
     * Configure the global locks per resource value.
     * Should be called once at application startup before any repair jobs are created.
     *
     * @param locksPerResource the number of concurrent locks per resource.
     */
    public static void configure(final int locksPerResource)
    {
        if (locksPerResource < MIN_LOCKS_PER_RESOURCE)
        {
            throw new IllegalArgumentException("locksPerResource must be at least 1");
        }
        CONFIGURED_LOCKS_PER_RESOURCE.set(locksPerResource);
        LOG.info("RepairLockFactory configured with {} locks per resource", locksPerResource);
    }

    /**
     * Get the current locks per resource value.
     * @return current locks per resource
     */
    public static int getLocksPerResource()
    {
        return CONFIGURED_LOCKS_PER_RESOURCE.get();
    }

    @Override
    public final LockFactory.DistributedLock getLock(final LockFactory lockFactory,
                                                     final Set<RepairResource> repairResources,
                                                     final Map<String, String> metadata,
                                                     final int priority,
                                                     final UUID nodeId) throws LockException
    {
        if (repairResources.isEmpty())
        {
            String msg = String.format("No datacenters to lock for %s", this);
            LOG.warn(msg);
            throw new LockException(msg);
        }

        validateNoCachedFailures(nodeId, lockFactory, repairResources);

        Collection<LockFactory.DistributedLock> locks = getRepairResourceLocks(lockFactory,
                repairResources,
                metadata,
                priority,
                nodeId);

        return new LockCollection(locks);
    }

    private void validateNoCachedFailures(final UUID nodeId, final LockFactory lockFactory, final Set<RepairResource> repairResources)
                                                                                                                    throws LockException
    {
        for (RepairResource repairResource : repairResources)
        {
            int slots = effectiveMaxSlots(repairResource);
            Optional<LockException> cachedException = lockFactory.getCachedFailure(nodeId, repairResource.getDataCenter(),
                    repairResource.getResourceName(slots));
            if (cachedException.isPresent())
            {
                LockException e = cachedException.get();
                LOG.debug("Found cached locking failure for {}, rethrowing", repairResource, e);
                throw e;
            }
        }
    }

    /**
     * Resolve the effective number of lock slots for a resource: the resource's own value if set,
     * otherwise the globally configured value.
     *
     * @param repairResource the resource.
     * @return the number of slots to use.
     */
    private static int effectiveMaxSlots(final RepairResource repairResource)
    {
        int maxSlots = repairResource.getMaxSlots();
        if (maxSlots == RepairResource.USE_GLOBAL_SLOTS)
        {
            return getLocksPerResource();
        }
        return maxSlots;
    }

    private Collection<LockFactory.DistributedLock> getRepairResourceLocks(
                                                                           final LockFactory lockFactory,
                                                                           final Collection<RepairResource> repairResources,
                                                                           final Map<String, String> metadata,
                                                                           final int priority,
                                                                           final UUID nodeId)
                                                                                               throws LockException
    {
        // Sort resources to prevent ABBA deadlock
        List<RepairResource> sorted = repairResources.stream()
                .sorted(Comparator.comparing(RepairResource::toString))
                .collect(Collectors.toList());

        List<Semaphore> heldResourceGates = new ArrayList<>();
        for (RepairResource resource : sorted)
        {
            Semaphore gate = RESOURCE_GATES.computeIfAbsent(resource, k -> new Semaphore(1));
            gate.acquireUninterruptibly();
            heldResourceGates.add(gate);
        }

        try (TemporaryLockHolder lockHolder = new TemporaryLockHolder())
        {
            for (RepairResource repairResource : sorted)
            {
                try
                {
                    lockHolder.add(getLockForRepairResource(lockFactory, repairResource, metadata, priority, nodeId));
                }
                catch (LockException e)
                {
                    LOG.debug("{} - Unable to get repair resource lock '{}', releasing previously acquired locks",
                            this,
                            repairResource,
                            e);
                    throw e;
                }
            }

            return lockHolder.getAndClear();
        }
        finally
        {
            for (Semaphore gate : heldResourceGates)
            {
                gate.release();
            }
        }
    }

    private LockFactory.DistributedLock getLockForRepairResource(
                                                                 final LockFactory lockFactory,
                                                                 final RepairResource repairResource,
                                                                 final Map<String, String> metadata,
                                                                 final int priority,
                                                                 final UUID nodeId)
                                                                                     throws LockException
    {
        LockFactory.DistributedLock myLock;
        String dataCenter = repairResource.getDataCenter();
        int locksPerResource = effectiveMaxSlots(repairResource);

        LockException saturationCause = null;
        int startLock = LOCK_COUNTER.getAndIncrement();
        for (int i = 0; i < locksPerResource; i++)
        {
            int lockNumber = ((startLock + i) % locksPerResource) + 1;
            String resource = repairResource.getResourceName(lockNumber);

            Semaphore gate = LOCAL_GATES.computeIfAbsent(resource, k -> new Semaphore(1));
            if (!gate.tryAcquire())
            {
                LOG.debug("Local gate busy for {}, trying next slot", resource);
                continue;
            }

            try
            {
                myLock = lockFactory.tryLock(dataCenter, resource, priority, metadata, nodeId);
                if (myLock != null)
                {
                    return new LocallyGatedLock(myLock, gate);
                }
            }
            catch (LockClientSaturationException e)
            {
                LOG.debug("Lock ({} in datacenter {}) timed out client-side, trying next lock", resource, dataCenter,
                        e);
                // Remember a client-side saturation failure so the final exhaustion exception can carry it,
                // letting callers distinguish ecChronos saturation from genuine resource exhaustion (#1852).
                saturationCause = e;
            }
            catch (LockException e)
            {
                LOG.debug("Lock ({} in datacenter {}) got error, trying next lock",
                        resource,
                        dataCenter,
                        e);
            }
            gate.release();
        }

        if (saturationCause != null)
        {
            String satMsg = String.format("Lock resources exhausted for %s due to client-side timeouts "
                    + "(ecChronos appears saturated)", repairResource);
            LOG.debug(satMsg);
            throw new LockClientSaturationException(satMsg, saturationCause);
        }
        String msg = String.format("Lock resources exhausted for %s", repairResource);
        LOG.debug(msg);
        throw new LockException(msg);
    }

    private static final class LocallyGatedLock implements LockFactory.DistributedLock
    {
        private final LockFactory.DistributedLock myDelegate;
        private final Semaphore myGate;

        LocallyGatedLock(final LockFactory.DistributedLock delegate, final Semaphore gate)
        {
            myDelegate = delegate;
            myGate = gate;
        }

        @Override
        public void close()
        {
            try
            {
                myDelegate.close();
            }
            finally
            {
                myGate.release();
            }
        }
    }

    static class TemporaryLockHolder implements AutoCloseable
    {
        private final List<LockFactory.DistributedLock> temporaryLocks = new ArrayList<>();

        void add(final LockFactory.DistributedLock lock)
        {
            temporaryLocks.add(lock);
        }

        Collection<LockFactory.DistributedLock> getAndClear()
        {
            Collection<LockFactory.DistributedLock> allLocks = new ArrayList<>(temporaryLocks);
            temporaryLocks.clear();
            return allLocks;
        }

        @Override
        public void close()
        {
            for (LockFactory.DistributedLock lock : temporaryLocks)
            {
                try
                {
                    lock.close();
                }
                catch (Exception e)
                {
                    LOG.warn("Unable to release temporary lock {} for {} ", lock, this, e);
                }
            }
        }
    }
}
