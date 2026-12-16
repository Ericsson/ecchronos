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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.scheduler;

import com.ericsson.bss.cassandra.ecchronos.utils.collections.OrderedCollections;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.RepairLockType;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.IncrementalOnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.OnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.OnDemandStatus;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.OngoingJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.SingleSessionOnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.VnodeOnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxyFactory;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession.ReplicatedRangesCoverage;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.DataCenterSelection;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistory;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicationState;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairMetrics;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;

import static com.ericsson.bss.cassandra.ecchronos.core.impl.table.MockTableReferenceFactory.tableReference;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.Silent.class)
public class TestOnDemandRepairJobFactory
{
    private static final TableReference TABLE_REFERENCE = tableReference("keyspace1", "table1");

    @Mock
    private DistributedJmxProxyFactory myJmxProxyFactory;
    @Mock
    private TableRepairMetrics myTableRepairMetrics;
    @Mock
    private ReplicationState myReplicationState;
    @Mock
    private RepairHistory myRepairHistory;
    @Mock
    private OnDemandStatus myOnDemandStatus;
    @Mock
    private Node myNode;
    @Mock
    private OngoingJob myOngoingJob;
    @Mock
    private BiConsumer<UUID, UUID> myOnFinishedHook;

    private OnDemandRepairJobFactory myFactory;
    private final UUID myNodeId = UUID.randomUUID();

    private final ListAppender<ILoggingEvent> myLogAppender = new ListAppender<>();
    private final Logger myCoverageLogger = (Logger) org.slf4j.LoggerFactory.getLogger(ReplicatedRangesCoverage.class);

    @After
    public void detachLogAppender()
    {
        myCoverageLogger.detachAppender(myLogAppender);
        myLogAppender.stop();
    }

    @Before
    public void setup()
    {
        myLogAppender.start();
        myCoverageLogger.addAppender(myLogAppender);
        Map<UUID, Node> nodeMap = new HashMap<>();
        nodeMap.put(myNodeId, myNode);
        when(myOnDemandStatus.getNodes()).thenReturn(nodeMap);
        when(myNode.getHostId()).thenReturn(myNodeId);
        when(myOngoingJob.getTableReference()).thenReturn(TABLE_REFERENCE);
        when(myOngoingJob.getHostId()).thenReturn(myNodeId);
        when(myOngoingJob.getJobId()).thenReturn(UUID.randomUUID());

        myFactory = OnDemandRepairJobFactory.builder()
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withReplicationState(myReplicationState)
                .withRepairLockType(RepairLockType.VNODE)
                .withRepairHistory(myRepairHistory)
                .withRepairConfiguration(RepairConfiguration.DEFAULT)
                .withOnDemandStatus(myOnDemandStatus)
                .withOnFinishedHook(myOnFinishedHook)
                .build();
    }

    @Test
    public void testCreateVnodeJobFromOngoingJob()
    {
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.VNODE);

        OnDemandRepairJob job = myFactory.createFromOngoingJob(myOngoingJob);

        assertThat(job).isInstanceOf(VnodeOnDemandRepairJob.class);
        assertThat(job.getOngoingJob()).isEqualTo(myOngoingJob);
    }

    @Test
    public void testCreateParallelVnodeJobFromOngoingJob()
    {
        // PARALLEL_VNODE is not a separate on-demand job class: it is created as a VnodeOnDemandRepairJob like
        // VNODE. Pinned so that making the factory dispatch explicit (issue #1989) does not change it.
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.PARALLEL_VNODE);

        OnDemandRepairJob job = myFactory.createFromOngoingJob(myOngoingJob);

        assertThat(job).isInstanceOf(VnodeOnDemandRepairJob.class);
        assertThat(job.getOngoingJob()).isEqualTo(myOngoingJob);
    }

    @Test
    public void testCreatePrimaryRangeJobFromOngoingJob()
    {
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.PRIMARY_RANGE);
        when(myReplicationState.getReplicas(TABLE_REFERENCE, myNode)).thenReturn(OrderedCollections.setOf(mock(DriverNode.class)));

        OnDemandRepairJob job = myFactory.createFromOngoingJob(myOngoingJob);

        assertThat(job).isExactlyInstanceOf(SingleSessionOnDemandRepairJob.class);
        assertThat(job.getOngoingJob()).isEqualTo(myOngoingJob);
        assertThat(job.getRepairConfiguration().getRepairType()).isEqualTo(RepairType.PRIMARY_RANGE);
    }

    @Test
    public void testCreateAllReplicatedRangesJobFromOngoingJob()
    {
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.ALL_REPLICATED_RANGES);
        when(myReplicationState.getReplicas(TABLE_REFERENCE, myNode)).thenReturn(OrderedCollections.setOf(mock(DriverNode.class)));

        OnDemandRepairJob job = myFactory.createFromOngoingJob(myOngoingJob);

        assertThat(job).isExactlyInstanceOf(SingleSessionOnDemandRepairJob.class);
        assertThat(job.getRepairConfiguration().getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
    }

    private OnDemandRepairJobFactory factoryWith(final RepairConfiguration globalConfiguration)
    {
        return OnDemandRepairJobFactory.builder()
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withReplicationState(myReplicationState)
                .withRepairLockType(RepairLockType.VNODE)
                .withRepairHistory(myRepairHistory)
                .withRepairConfiguration(globalConfiguration)
                .withOnDemandStatus(myOnDemandStatus)
                .withOnFinishedHook(myOnFinishedHook)
                .build();
    }

    private boolean warnedAbout(final String text)
    {
        return myLogAppender.list.stream()
                .anyMatch(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains(text));
    }

    @Test
    public void testNewAllReplicatedRangesJobWarnsAboutAListedDataCenterTheTableIsNotReplicatedTo()
    {
        DriverNode replica = mock(DriverNode.class);
        when(replica.getDatacenter()).thenReturn("dc1");
        when(myNode.getDatacenter()).thenReturn("dc1");
        when(myReplicationState.getReplicas(any(), any())).thenReturn(OrderedCollections.setOf(replica));
        // On demand repairs use the global repair configuration.
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.ALL_REPLICATED_RANGES)
                .withDataCenters(java.util.List.of("dc1", "dcMisspelled"))
                .build());

        factory.createNewJob(TABLE_REFERENCE, false, RepairType.ALL_REPLICATED_RANGES, myNodeId);

        assertThat(warnedAbout("dcMisspelled")).isTrue();
    }

    @Test
    public void testNewJobOfAnotherRepairTypeIsNotCheckedForDataCenters()
    {
        DriverNode replica = mock(DriverNode.class);
        when(replica.getDatacenter()).thenReturn("dc1");
        when(myNode.getDatacenter()).thenReturn("dc1");
        when(myReplicationState.getReplicas(any(), any())).thenReturn(OrderedCollections.setOf(replica));
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.ALL_REPLICATED_RANGES)
                .withDataCenters(java.util.List.of("dcMisspelled"))
                .build());

        factory.createNewJob(TABLE_REFERENCE, false, RepairType.PRIMARY_RANGE, myNodeId);

        assertThat(warnedAbout("dcMisspelled")).isFalse();
    }

    @Test
    public void testAnOnDemandJobKeepsTheDataCentersOfTheGlobalConfiguration()
    {
        DriverNode replica = mock(DriverNode.class);
        when(replica.getDatacenter()).thenReturn("dc1");
        when(myNode.getDatacenter()).thenReturn("dc1");
        when(myReplicationState.getReplicas(any(), any())).thenReturn(OrderedCollections.setOf(replica));
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.ALL_REPLICATED_RANGES);
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.VNODE)
                .withRandomDataCenters(2)
                .build());

        OnDemandRepairJob job = factory.createFromOngoingJob(myOngoingJob);

        // The configuration is copied with the repair type of the request, and nothing else is lost.
        assertThat(job.getRepairConfiguration().getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
        assertThat(job.getRepairConfiguration().getRandomDataCenters()).hasValue(2);
    }

    @Test
    public void testNewJobDataCentersReplaceTheOnesOfTheGlobalConfiguration()
    {
        mockReplicaInDc1();
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.VNODE)
                .withRandomDataCenters(2)
                .build());

        OnDemandRepairJob job = factory.createNewJob(TABLE_REFERENCE, false, RepairType.ALL_REPLICATED_RANGES,
                myNodeId, DataCenterSelection.of(java.util.List.of("dc1", "dc2"), null));

        assertThat(job.getRepairConfiguration().getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
        assertThat(job.getRepairConfiguration().getDataCenters()).containsExactly("dc1", "dc2");
        assertThat(job.getRepairConfiguration().getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testNewJobRandomDataCentersReplaceTheDataCentersOfTheGlobalConfiguration()
    {
        mockReplicaInDc1();
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.VNODE)
                .withDataCenters(java.util.List.of("dc1"))
                .build());

        OnDemandRepairJob job = factory.createNewJob(TABLE_REFERENCE, false, RepairType.ALL_REPLICATED_RANGES,
                myNodeId, DataCenterSelection.of(null, 0));

        assertThat(job.getRepairConfiguration().getDataCenters()).isEmpty();
        assertThat(job.getRepairConfiguration().getRandomDataCenters()).hasValue(0);
    }

    @Test
    public void testNewJobWithoutDataCentersKeepsTheOnesOfTheGlobalConfiguration()
    {
        mockReplicaInDc1();
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.VNODE)
                .withDataCenters(java.util.List.of("dc1"))
                .build());

        OnDemandRepairJob job = factory.createNewJob(TABLE_REFERENCE, false, RepairType.ALL_REPLICATED_RANGES,
                myNodeId, DataCenterSelection.none());

        assertThat(job.getRepairConfiguration().getDataCenters()).containsExactly("dc1");
    }

    @Test
    public void testNewJobWarnsAboutADataCenterOfTheRequestTheTableIsNotReplicatedTo()
    {
        mockReplicaInDc1();
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withRepairType(RepairType.ALL_REPLICATED_RANGES)
                .withDataCenters(java.util.List.of("dc1", "dcOfTheConfiguration"))
                .build());

        factory.createNewJob(TABLE_REFERENCE, false, RepairType.ALL_REPLICATED_RANGES, myNodeId,
                DataCenterSelection.of(java.util.List.of("dc1", "dcOfTheRequest"), null));

        assertThat(warnedAbout("dcOfTheRequest")).isTrue();
        assertThat(warnedAbout("dcOfTheConfiguration")).isFalse();
    }

    @Test
    public void testNewJobRejectsDataCentersForOtherRepairTypes()
    {
        DataCenterSelection selection = DataCenterSelection.of(java.util.List.of("dc1"), null);
        for (RepairType type : new RepairType[] {RepairType.VNODE, RepairType.PARALLEL_VNODE,
                RepairType.INCREMENTAL, RepairType.PRIMARY_RANGE})
        {
            assertThatThrownBy(() -> myFactory.createNewJob(TABLE_REFERENCE, false, type, myNodeId, selection))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> myFactory.createNewJob(TABLE_REFERENCE, false, type, myNodeId,
                    DataCenterSelection.of(null, 0)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    public void testPolledJobUsesTheDataCentersOfTheGlobalConfiguration()
    {
        mockReplicaInDc1();
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.ALL_REPLICATED_RANGES);
        OnDemandRepairJobFactory factory = factoryWith(RepairConfiguration.newBuilder()
                .withDataCenters(java.util.List.of("dc1"))
                .build());

        OnDemandRepairJob job = factory.createFromOngoingJob(myOngoingJob);

        assertThat(job.getRepairConfiguration().getDataCenters()).containsExactly("dc1");
    }

    private void mockReplicaInDc1()
    {
        DriverNode replica = mock(DriverNode.class);
        when(replica.getDatacenter()).thenReturn("dc1");
        when(myNode.getDatacenter()).thenReturn("dc1");
        when(myReplicationState.getReplicas(any(), any())).thenReturn(OrderedCollections.setOf(replica));
    }

    @Test
    public void testNewAllReplicatedRangesJobChecksWhichRangesTheManagedNodesReach()
    {
        when(myReplicationState.getReplicas(any(), any())).thenReturn(OrderedCollections.setOf(mock(DriverNode.class)));

        myFactory.createNewJob(TABLE_REFERENCE, false, RepairType.ALL_REPLICATED_RANGES, myNodeId);

        verify(myReplicationState).getTokenRanges(TABLE_REFERENCE, myNode);
    }

    @Test
    public void testNewJobsOfOtherRepairTypesDoNotCheckWhichRangesAreReached()
    {
        when(myReplicationState.getReplicas(any(), any())).thenReturn(OrderedCollections.setOf(mock(DriverNode.class)));

        myFactory.createNewJob(TABLE_REFERENCE, false, RepairType.PRIMARY_RANGE, myNodeId);

        verify(myReplicationState, never()).getTokenRanges(any(), any());
    }

    @Test
    public void testCreateIncrementalJobFromOngoingJob()
    {
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.INCREMENTAL);
        when(myReplicationState.getReplicas(TABLE_REFERENCE, myNode)).thenReturn(OrderedCollections.setOf(mock(DriverNode.class)));

        OnDemandRepairJob job = myFactory.createFromOngoingJob(myOngoingJob);

        assertThat(job).isInstanceOf(IncrementalOnDemandRepairJob.class);
        assertThat(job.getOngoingJob()).isEqualTo(myOngoingJob);
    }

    @Test
    public void testCreateIncrementalJobWithCassandraMetrics()
    {
        // Issue #1814: the factory forwards CassandraMetrics so Layer A confirmation is active on the on-demand path.
        when(myOngoingJob.getRepairType()).thenReturn(RepairType.INCREMENTAL);
        when(myReplicationState.getReplicas(TABLE_REFERENCE, myNode)).thenReturn(OrderedCollections.setOf(mock(DriverNode.class)));

        OnDemandRepairJobFactory factoryWithMetrics = OnDemandRepairJobFactory.builder()
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withReplicationState(myReplicationState)
                .withRepairLockType(RepairLockType.VNODE)
                .withRepairHistory(myRepairHistory)
                .withRepairConfiguration(RepairConfiguration.DEFAULT)
                .withOnDemandStatus(myOnDemandStatus)
                .withOnFinishedHook(myOnFinishedHook)
                .withCassandraMetrics(mock(com.ericsson.bss.cassandra.ecchronos.core.impl.metrics.CassandraMetrics.class))
                .build();

        OnDemandRepairJob job = factoryWithMetrics.createFromOngoingJob(myOngoingJob);

        assertThat(job).isInstanceOf(IncrementalOnDemandRepairJob.class);
        assertThat(job.getOngoingJob()).isEqualTo(myOngoingJob);
    }
}
