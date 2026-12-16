/*
 * Copyright 2026 Telefonaktiebolaget LM Ericsson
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

import com.ericsson.bss.cassandra.ecchronos.utils.collections.OrderedCollections;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.SingleSessionRepairResourceFactory;
import com.ericsson.bss.cassandra.ecchronos.core.locks.LockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResource;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicaRepairGroup;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.LockException;
import java.util.List;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The effect of the number of slots of the datacenter locks of single session repair, with the real resource factory
 * and the real repair lock factory on a lock factory that works like the lock table: a lock is held by whoever took it,
 * until it is closed. It shows which repairs can hold the locks at the same time, which a real cluster would show
 * only by chance, as it depends on when each node happens to look for work.
 */
public class TestSingleSessionLockSlots
{
    private static final RepairLockFactoryImpl REPAIR_LOCK_FACTORY = new RepairLockFactoryImpl();
    private static final Map<String, String> METADATA = Collections.emptyMap();

    private final HeldLocks myLockTable = new HeldLocks();

    @Before
    public void reset()
    {
        RepairLockFactoryImpl.resetLocalGates();
        SingleSessionRepairResourceFactory.configure(1);
    }

    @After
    public void restoreTheDefaultSlots()
    {
        SingleSessionRepairResourceFactory.configure(1);
    }

    @Test
    public void testOneSlotAllowsOneRepairPerDataCenter() throws LockException
    {
        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1");

        assertThatThrownBy(() -> lockFor("ks", "table2", "DC1")).isInstanceOf(LockException.class);

        first.close();
        lockFor("ks", "table2", "DC1").close();
    }

    @Test
    public void testTwoSlotsAllowTwoRepairsOfDifferentTablesAtTheSameTime() throws LockException
    {
        SingleSessionRepairResourceFactory.configure(2);

        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1");
        LockFactory.DistributedLock second = lockFor("ks", "table2", "DC1");

        assertThat(myLockTable.held()).containsExactly(
                "RepairResource-PrimaryRange-DC1-1",
                "RepairResource-PrimaryRange-DC1-2",
                "RepairResource-ks.table1-1",
                "RepairResource-ks.table2-1");
        first.close();
        second.close();
        assertThat(myLockTable.held()).isEmpty();
    }

    @Test
    public void testTwoSlotsDoNotAllowAThirdRepairUntilOneFinishes() throws LockException
    {
        SingleSessionRepairResourceFactory.configure(2);
        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1");
        LockFactory.DistributedLock second = lockFor("ks", "table2", "DC1");

        assertThatThrownBy(() -> lockFor("ks", "table3", "DC1")).isInstanceOf(LockException.class);
        // The failed attempt took nothing that is left behind.
        assertThat(myLockTable.held()).hasSize(4);

        first.close();
        LockFactory.DistributedLock third = lockFor("ks", "table3", "DC1");
        assertThat(myLockTable.held()).contains("RepairResource-ks.table3-1", "RepairResource-ks.table2-1");
        second.close();
        third.close();
    }

    @Test
    public void testTwoSlotsNeverAllowTwoRepairsOfTheSameTable() throws LockException
    {
        SingleSessionRepairResourceFactory.configure(2);
        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1");

        // The table lock has one slot, so the second datacenter slot does not help.
        assertThatThrownBy(() -> lockFor("ks", "table1", "DC1")).isInstanceOf(LockException.class);
        // One slot of the datacenter is held, which one depends on where the lock factory started to look, so it is
        // not named.
        assertThat(myLockTable.held()).hasSize(2).contains("RepairResource-ks.table1-1");
        assertThat(myLockTable.held()).filteredOn(name -> name.startsWith("RepairResource-PrimaryRange-DC1-"))
                .hasSize(1);

        first.close();
    }

    @Test
    public void testEveryDataCenterOfARepairHasItsOwnSlots() throws LockException
    {
        SingleSessionRepairResourceFactory.configure(2);

        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1", "DC2");
        LockFactory.DistributedLock second = lockFor("ks", "table2", "DC1", "DC2");

        assertThat(myLockTable.held()).contains(
                "RepairResource-PrimaryRange-DC1-1", "RepairResource-PrimaryRange-DC1-2",
                "RepairResource-PrimaryRange-DC2-1", "RepairResource-PrimaryRange-DC2-2");
        // A repair that involves a datacenter that is full waits, also when its other datacenter is free.
        assertThatThrownBy(() -> lockFor("ks", "table3", "DC1")).isInstanceOf(LockException.class);
        first.close();
        second.close();
    }

    @Test
    public void testARepairOfOtherDataCentersIsNotBlockedByAFullDataCenter() throws LockException
    {
        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1");

        LockFactory.DistributedLock other = lockFor("ks", "table2", "DC2");

        assertThat(myLockTable.held()).contains("RepairResource-PrimaryRange-DC1-1", "RepairResource-PrimaryRange-DC2-1");
        first.close();
        other.close();
    }

    @Test
    public void testOnlyTheSlotsOfTheLoweredValueAreTakenFromThenOn() throws LockException
    {
        SingleSessionRepairResourceFactory.configure(2);
        LockFactory.DistributedLock first = lockFor("ks", "table1", "DC1");
        LockFactory.DistributedLock second = lockFor("ks", "table2", "DC1");

        SingleSessionRepairResourceFactory.configure(1);
        // The repairs that hold slots keep them, whatever the value is now.
        assertThat(myLockTable.held()).contains("RepairResource-PrimaryRange-DC1-1", "RepairResource-PrimaryRange-DC1-2");
        first.close();
        second.close();

        LockFactory.DistributedLock third = lockFor("ks", "table3", "DC1");

        assertThat(myLockTable.held()).contains("RepairResource-PrimaryRange-DC1-1")
                .doesNotContain("RepairResource-PrimaryRange-DC1-2");
        assertThatThrownBy(() -> lockFor("ks", "table4", "DC1")).isInstanceOf(LockException.class);
        third.close();
    }

    private LockFactory.DistributedLock lockFor(final String keyspace, final String table, final String... dataCenters)
            throws LockException
    {
        TableReference tableReference = mock(TableReference.class);
        when(tableReference.getKeyspace()).thenReturn(keyspace);
        when(tableReference.getTable()).thenReturn(table);
        Set<DriverNode> nodes = new HashSet<>();
        for (String dataCenter : dataCenters)
        {
            DriverNode node = mock(DriverNode.class);
            when(node.getDatacenter()).thenReturn(dataCenter);
            when(node.getId()).thenReturn(UUID.randomUUID());
            nodes.add(node);
        }
        ReplicaRepairGroup group = new ReplicaRepairGroup(OrderedCollections.setCopyOf(nodes), List.of(), 0L);
        Set<RepairResource> resources = new SingleSessionRepairResourceFactory(tableReference)
                .getRepairResources(group);
        return REPAIR_LOCK_FACTORY.getLock(myLockTable, resources, METADATA, 1, UUID.randomUUID());
    }

    /** A lock factory that works like the lock table: a lock is held until it is closed, and there is one holder. */
    private static final class HeldLocks implements LockFactory
    {
        private final Set<String> myHeld = new TreeSet<>();

        @Override
        public synchronized DistributedLock tryLock(final String dataCenter, final String resource, final int priority,
                final Map<String, String> metadata, final UUID hostId)
        {
            if (!myHeld.add(resource))
            {
                return null;
            }
            return () ->
            {
                synchronized (HeldLocks.this)
                {
                    myHeld.remove(resource);
                }
            };
        }

        @Override
        public Map<String, String> getLockMetadata(final String resource)
        {
            return Collections.emptyMap();
        }

        synchronized Set<String> held()
        {
            return new TreeSet<>(myHeld);
        }
    }
}
