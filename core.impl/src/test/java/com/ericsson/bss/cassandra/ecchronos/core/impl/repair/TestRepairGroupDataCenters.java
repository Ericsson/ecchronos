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

import static com.ericsson.bss.cassandra.ecchronos.core.impl.table.MockTableReferenceFactory.tableReference;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.SingleSessionRepairResourceFactory;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession.DataCenterSelector;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession.SingleSessionRepairTask;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxyFactory;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairLockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResource;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairOptions;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistory;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicaRepairGroup;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairMetrics;
import com.ericsson.bss.cassandra.ecchronos.data.repairhistory.RepairHistoryService;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import com.google.common.collect.ImmutableList;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

/**
 * The datacenters a repair group of type ALL_REPLICATED_RANGES involves, when the repair configuration restricts them.
 * The locks are taken before the repair command is made, so what is shown here is that the locks, the participants and
 * the command are for the same datacenters, which the group selects once.
 */
@RunWith(MockitoJUnitRunner.Silent.class)
public class TestRepairGroupDataCenters
{
    private static final TableReference TABLE_REFERENCE = tableReference("keyspace", "table");
    private static final String GLOBAL_LOCK_DATA_CENTER = "global";

    @Mock
    private DistributedJmxProxyFactory myJmxProxyFactory;
    @Mock
    private TableRepairMetrics myTableRepairMetrics;
    @Mock
    private RepairHistoryService myRepairHistoryService;
    @Mock
    private RepairHistory.RepairSession myRepairSession;
    @Mock
    private RepairLockFactory myRepairLockFactory;
    @Mock
    private Node myNode;

    private final UUID myNodeId = UUID.randomUUID();
    private final UUID myJobId = UUID.randomUUID();

    private DriverNode myCoordinator;
    private ReplicaRepairGroup myReplicas;

    @Before
    public void setup()
    {
        when(myJmxProxyFactory.getMaxWaitTimeInMinutes()).thenReturn(40);
        when(myRepairHistoryService.newSession(any(), any(), any(), any(), any(), any())).thenReturn(myRepairSession);
        when(myNode.getHostId()).thenReturn(myNodeId);
        when(myNode.getDatacenter()).thenReturn("dc1");

        // The coordinator and one more replica in dc1, and one replica in each of dc2, dc3 and dc4.
        myCoordinator = replica("dc1", myNodeId);
        Set<DriverNode> replicas = new HashSet<>(List.of(myCoordinator, replica("dc1", UUID.randomUUID()),
                replica("dc2", UUID.randomUUID()), replica("dc3", UUID.randomUUID()),
                replica("dc4", UUID.randomUUID())));
        myReplicas = new ReplicaRepairGroup(replicas, ImmutableList.of(), System.currentTimeMillis());
    }

    private static DriverNode replica(final String dataCenter, final UUID id)
    {
        DriverNode node = mock(DriverNode.class);
        when(node.getDatacenter()).thenReturn(dataCenter);
        when(node.getId()).thenReturn(id);
        return node;
    }

    private static RepairConfiguration configuration(final RepairType type, final List<String> dataCenters,
            final Integer random)
    {
        RepairConfiguration.Builder builder = RepairConfiguration.newBuilder().withRepairType(type)
                .withDataCenters(dataCenters);
        if (random != null)
        {
            builder.withRandomDataCenters(random);
        }
        return builder.build();
    }

    private RepairGroup group(final RepairConfiguration configuration, final long seed)
    {
        return RepairGroup.newBuilder()
                .withTableReference(TABLE_REFERENCE)
                .withRepairConfiguration(configuration)
                .withReplicaRepairGroup(myReplicas)
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withRepairHistory(myRepairHistoryService)
                .withJobId(myJobId)
                .withRepairResourceFactory(new SingleSessionRepairResourceFactory(TABLE_REFERENCE))
                .withRepairLockFactory(myRepairLockFactory)
                .withDataCenterSelector(new DataCenterSelector(new Random(seed)))
                .withNode(myNode)
                .build(1);
    }

    private static Set<String> lockedDataCenters(final RepairGroup group)
    {
        return group.getRepairResources().stream()
                .map(RepairResource::getDataCenter)
                .filter(dataCenter -> !GLOBAL_LOCK_DATA_CENTER.equals(dataCenter))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> optionsOf(final RepairGroup group) throws Exception
    {
        Collection<RepairTask> tasks = group.getRepairTasks(UUID.randomUUID());
        assertThat(tasks).hasSize(1);
        Method getOptions = SingleSessionRepairTask.class.getDeclaredMethod("getOptions");
        getOptions.setAccessible(true);
        return (Map<String, String>) getOptions.invoke(tasks.iterator().next());
    }

    private static Set<String> optionDataCenters(final Map<String, String> options)
    {
        String value = options.get(RepairOptions.DATACENTERS_KEY);
        return value == null ? Set.of() : new TreeSet<>(List.of(value.split(",")));
    }

    /** The datacenters of the participants the group recorded in the history, after its tasks were created. */
    private Set<String> participantDataCenters(final RepairType type)
    {
        ArgumentCaptor<Set<DriverNode>> participants = ArgumentCaptor.forClass(Set.class);
        verify(myRepairHistoryService, atLeastOnce()).newSession(any(), eq(TABLE_REFERENCE), eq(myJobId), any(),
                participants.capture(), eq(type));
        return participants.getValue().stream().map(DriverNode::getDatacenter)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    // --- not restricted ---------------------------------------------------------------

    @Test
    public void testWithoutDataCentersEveryDataCenterIsLockedAndRepaired() throws Exception
    {
        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), null), 1);

        Map<String, String> options = optionsOf(group);

        assertThat(lockedDataCenters(group)).containsExactly("dc1", "dc2", "dc3", "dc4");
        assertThat(options).doesNotContainKey(RepairOptions.DATACENTERS_KEY);
        assertThat(participantDataCenters(RepairType.ALL_REPLICATED_RANGES)).containsExactly("dc1", "dc2", "dc3", "dc4");
    }

    // --- a list of datacenters ------------------------------------------------------------

    @Test
    public void testListedDataCentersAndTheLocalOneAreLockedAndRepaired() throws Exception
    {
        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of("dc3"), null), 1);

        Map<String, String> options = optionsOf(group);

        assertThat(lockedDataCenters(group)).containsExactly("dc1", "dc3");
        assertThat(options).containsEntry(RepairOptions.DATACENTERS_KEY, "dc1,dc3");
        assertThat(participantDataCenters(RepairType.ALL_REPLICATED_RANGES)).containsExactly("dc1", "dc3");
    }

    @Test
    public void testTheTableLockIsStillTakenWhenTheDataCentersAreRestricted()
    {
        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of("dc2"), null), 1);

        assertThat(group.getRepairResources()).extracting(RepairResource::getDataCenter)
                .contains(GLOBAL_LOCK_DATA_CENTER);
        assertThat(group.getRepairResources()).hasSize(3);
    }

    @Test
    public void testAListedDataCenterThatTheTableIsNotReplicatedToIsNeitherLockedNorRepaired() throws Exception
    {
        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of("dc2", "dc9"), null), 1);

        Map<String, String> options = optionsOf(group);

        assertThat(lockedDataCenters(group)).containsExactly("dc1", "dc2");
        assertThat(options).containsEntry(RepairOptions.DATACENTERS_KEY, "dc1,dc2");
    }

    // --- a number of random datacenters ------------------------------------------------------

    @Test
    public void testZeroRandomDataCentersRepairsTheLocalDataCenterOnly() throws Exception
    {
        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), 0), 1);

        Map<String, String> options = optionsOf(group);

        assertThat(lockedDataCenters(group)).containsExactly("dc1");
        assertThat(options).containsEntry(RepairOptions.DATACENTERS_KEY, "dc1");
        assertThat(participantDataCenters(RepairType.ALL_REPLICATED_RANGES)).containsExactly("dc1");
    }

    @Test
    public void testTheLocksTheParticipantsAndTheCommandAreForTheSameRandomDataCenters() throws Exception
    {
        for (long seed = 0; seed < 25; seed++)
        {
            RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), 2), seed);

            Set<String> locked = lockedDataCenters(group);
            Set<String> commanded = optionDataCenters(optionsOf(group));
            Set<String> participating = participantDataCenters(RepairType.ALL_REPLICATED_RANGES);

            assertThat(locked).hasSize(3).contains("dc1");
            assertThat(commanded).isEqualTo(locked);
            assertThat(participating).isEqualTo(locked);
        }
    }

    @Test
    public void testAGroupKeepsItsSelectionWhenItsLocksAndTasksAreAskedForAgain() throws Exception
    {
        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), 1), 3);

        Set<String> firstLocks = lockedDataCenters(group);
        Set<String> firstCommand = optionDataCenters(optionsOf(group));

        for (int ask = 0; ask < 20; ask++)
        {
            assertThat(lockedDataCenters(group)).isEqualTo(firstLocks);
            assertThat(optionDataCenters(optionsOf(group))).isEqualTo(firstCommand);
        }
        assertThat(firstCommand).isEqualTo(firstLocks);
    }

    @Test
    public void testEveryGroupSelectsAgain() throws Exception
    {
        Set<Set<String>> selections = new HashSet<>();
        Random random = new Random(11);
        RepairConfiguration configuration = configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), 1);
        for (int attempt = 0; attempt < 60; attempt++)
        {
            RepairGroup group = RepairGroup.newBuilder()
                    .withTableReference(TABLE_REFERENCE)
                    .withRepairConfiguration(configuration)
                    .withReplicaRepairGroup(myReplicas)
                    .withJmxProxyFactory(myJmxProxyFactory)
                    .withTableRepairMetrics(myTableRepairMetrics)
                    .withRepairHistory(myRepairHistoryService)
                    .withJobId(myJobId)
                    .withRepairResourceFactory(new SingleSessionRepairResourceFactory(TABLE_REFERENCE))
                    .withRepairLockFactory(myRepairLockFactory)
                    .withDataCenterSelector(new DataCenterSelector(random))
                    .withNode(myNode)
                    .build(1);
            selections.add(lockedDataCenters(group));
        }

        // One of dc2, dc3 and dc4 besides the local dc1.
        assertThat(selections).containsExactlyInAnyOrder(Set.of("dc1", "dc2"), Set.of("dc1", "dc3"),
                Set.of("dc1", "dc4"));
    }

    @Test
    public void testTheCoordinatorIsAlwaysAParticipant()
    {
        for (long seed = 0; seed < 25; seed++)
        {
            RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), 1), seed);
            group.getRepairTasks(myNodeId);
        }

        ArgumentCaptor<Set<DriverNode>> participants = ArgumentCaptor.forClass(Set.class);
        verify(myRepairHistoryService, atLeastOnce()).newSession(any(), any(), any(), any(), participants.capture(),
                any());
        // The repair history only accepts a session that has the coordinator as participant.
        assertThat(participants.getAllValues()).allSatisfy(set -> assertThat(set).contains(myCoordinator));
    }

    @Test
    public void testAGroupThatCannotKnowTheLocalDataCenterIsNotCreatedWhenTheDataCentersAreRestricted()
    {
        when(myNode.getDatacenter()).thenReturn(null);

        assertThatExceptionOfType(IllegalStateException.class)
                .isThrownBy(() -> group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of("dc2"), null), 1))
                .withMessageContaining(myNodeId.toString());
    }

    @Test
    public void testTheLocalDataCenterIsNotNeededWhenTheDataCentersAreNotRestricted()
    {
        when(myNode.getDatacenter()).thenReturn(null);

        RepairGroup group = group(configuration(RepairType.ALL_REPLICATED_RANGES, List.of(), null), 1);

        assertThat(lockedDataCenters(group)).containsExactly("dc1", "dc2", "dc3", "dc4");
    }

    // --- other repair types ---------------------------------------------------------------

    @Test
    public void testPrimaryRangeRepairIsNeverRestrictedToDataCenters() throws Exception
    {
        // Cassandra refuses a primary range repair of other datacenters than the local one.
        RepairGroup group = group(configuration(RepairType.PRIMARY_RANGE, List.of("dc2"), null), 1);

        Map<String, String> options = optionsOf(group);

        assertThat(lockedDataCenters(group)).containsExactly("dc1", "dc2", "dc3", "dc4");
        assertThat(options).doesNotContainKey(RepairOptions.DATACENTERS_KEY);
    }

    @Test
    public void testPrimaryRangeRepairIgnoresRandomDataCenters() throws Exception
    {
        RepairGroup group = group(configuration(RepairType.PRIMARY_RANGE, List.of(), 1), 1);

        assertThat(lockedDataCenters(group)).containsExactly("dc1", "dc2", "dc3", "dc4");
        assertThat(optionsOf(group)).doesNotContainKey(RepairOptions.DATACENTERS_KEY);
    }
}
