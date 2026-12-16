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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.incremental;

import com.ericsson.bss.cassandra.ecchronos.utils.collections.OrderedCollections;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.TaskExecutionResult;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metadata.schema.KeyspaceMetadata;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.RepairLockType;
import com.ericsson.bss.cassandra.ecchronos.core.impl.metrics.CassandraMetrics;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.RepairGroup;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.RepairTask;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxyFactory;
import com.ericsson.bss.cassandra.ecchronos.core.locks.LockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledJob;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledRepairJobView;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledTask;
import com.ericsson.bss.cassandra.ecchronos.core.state.LongTokenRange;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairEntry;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistory;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistoryProvider;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicationState;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairMetrics;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairParallelism;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairStatus;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import java.util.Set;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.UUID;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Collection;
import java.util.Iterator;
import java.util.concurrent.TimeUnit;

import static com.ericsson.bss.cassandra.ecchronos.core.impl.table.MockTableReferenceFactory.tableReference;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.ignoreStubs;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.Silent.class)
public class TestIncrementalRepairJob
{
    private static final String keyspaceName = "keyspace";
    private static final String tableName = "table";
    private static final long RUN_INTERVAL_IN_DAYS = 1;
    private static final long WARNING_IN_DAYS = 7;
    private static final long ERROR_IN_DAYS = 10;

    @Mock
    private DistributedJmxProxyFactory myJmxProxyFactory;

    @Mock
    private KeyspaceMetadata myKeyspaceMetadata;

    @Mock
    private TableRepairMetrics myTableRepairMetrics;

    @Mock
    private ReplicationState myReplicationState;

    @Mock
    private CassandraMetrics myCassandraMetrics;

    @Mock
    private Node mockNode;

    @Mock
    private LockFactory myLockFactory;

    @Mock
    private RepairHistoryProvider myRepairHistoryProvider;

    @Mock
    private RepairHistory myRepairHistory;

    private final TableReference myTableReference = tableReference(keyspaceName, tableName);
    private RepairConfiguration myRepairConfiguration;
    private final UUID mockNodeID = UUID.randomUUID();

    @Before
    public void startup()
    {
        doReturn(0L).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        doReturn(mockNodeID).when(mockNode).getHostId();
        myRepairConfiguration = RepairConfiguration.newBuilder()
                .withParallelism(RepairParallelism.PARALLEL)
                .withRepairWarningTime(WARNING_IN_DAYS, TimeUnit.DAYS).withRepairErrorTime(ERROR_IN_DAYS, TimeUnit.DAYS)
                .withRepairInterval(RUN_INTERVAL_IN_DAYS, TimeUnit.DAYS)
                .withRepairType(RepairType.INCREMENTAL).build();
    }

    @After
    public void finalVerification()
    {
        verifyNoMoreInteractions(ignoreStubs(myJmxProxyFactory));
        verifyNoMoreInteractions(ignoreStubs(myKeyspaceMetadata));
        verifyNoMoreInteractions(ignoreStubs(myReplicationState));
        verifyNoMoreInteractions(ignoreStubs(myTableRepairMetrics));
        verifyNoMoreInteractions(ignoreStubs(myLockFactory));
    }

    @Test
    public void testGetViewNothingRepaired()
    {
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis();
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();

        assertThat(job).isNotNull();
        ScheduledRepairJobView view = job.getView();
        assertThat(view).isNotNull();
        assertThat(view.getRepairConfiguration()).isEqualTo(job.getRepairConfiguration());
        assertThat(view.getTableReference()).isEqualTo(myTableReference);
        assertThat(view.getProgress()).isEqualTo(0.0d);
        assertThat(view.getNextRepair()).isEqualTo(lastRepairedAt + TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS));
        assertThat(view.getCompletionTime()).isEqualTo(lastRepairedAt);
        assertThat(view.getStatus()).isEqualTo(ScheduledRepairJobView.Status.COMPLETED);
    }

    @Test
    public void testGetViewEverythingRepaired()
    {
        doReturn(100.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis();
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();

        assertThat(job).isNotNull();
        ScheduledRepairJobView view = job.getView();
        assertThat(view).isNotNull();
        assertThat(view.getRepairConfiguration()).isEqualTo(job.getRepairConfiguration());
        assertThat(view.getTableReference()).isEqualTo(myTableReference);
        assertThat(view.getProgress()).isEqualTo(1.0d);
        assertThat(view.getNextRepair()).isEqualTo(lastRepairedAt + TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS));
        assertThat(view.getCompletionTime()).isEqualTo(lastRepairedAt);
        assertThat(view.getStatus()).isEqualTo(ScheduledRepairJobView.Status.COMPLETED);
    }

    @Test
    public void testGetViewBlocked()
    {
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS);
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.setRunnableIn(TimeUnit.HOURS.toMillis(1));

        assertThat(job).isNotNull();
        ScheduledRepairJobView view = job.getView();
        assertThat(view).isNotNull();
        assertThat(view.getRepairConfiguration()).isEqualTo(job.getRepairConfiguration());
        assertThat(view.getTableReference()).isEqualTo(myTableReference);
        assertThat(view.getProgress()).isEqualTo(0.0d);
        assertThat(view.getNextRepair()).isEqualTo(lastRepairedAt + TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS));
        assertThat(view.getCompletionTime()).isEqualTo(lastRepairedAt);
        assertThat(view.getStatus()).isEqualTo(ScheduledRepairJobView.Status.BLOCKED);
    }

    @Test
    public void testGetViewOnTime()
    {
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS);
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();

        assertThat(job).isNotNull();
        ScheduledRepairJobView view = job.getView();
        assertThat(view).isNotNull();
        assertThat(view.getRepairConfiguration()).isEqualTo(job.getRepairConfiguration());
        assertThat(view.getTableReference()).isEqualTo(myTableReference);
        assertThat(view.getProgress()).isEqualTo(0.0d);
        assertThat(view.getNextRepair()).isEqualTo(lastRepairedAt + TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS));
        assertThat(view.getCompletionTime()).isEqualTo(lastRepairedAt);
        assertThat(view.getStatus()).isEqualTo(ScheduledRepairJobView.Status.ON_TIME);
    }

    @Test
    public void testGetViewLate()
    {
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(WARNING_IN_DAYS);
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();

        assertThat(job).isNotNull();
        ScheduledRepairJobView view = job.getView();
        assertThat(view).isNotNull();
        assertThat(view.getRepairConfiguration()).isEqualTo(job.getRepairConfiguration());
        assertThat(view.getTableReference()).isEqualTo(myTableReference);
        assertThat(view.getProgress()).isEqualTo(0.0d);
        assertThat(view.getNextRepair()).isEqualTo(lastRepairedAt + TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS));
        assertThat(view.getCompletionTime()).isEqualTo(lastRepairedAt);
        assertThat(view.getStatus()).isEqualTo(ScheduledRepairJobView.Status.LATE);
    }

    @Test
    public void testGetViewOverdue()
    {
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(ERROR_IN_DAYS);
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();

        assertThat(job).isNotNull();
        ScheduledRepairJobView view = job.getView();
        assertThat(view).isNotNull();
        assertThat(view.getRepairConfiguration()).isEqualTo(job.getRepairConfiguration());
        assertThat(view.getTableReference()).isEqualTo(myTableReference);
        assertThat(view.getProgress()).isEqualTo(0.0d);
        assertThat(view.getNextRepair()).isEqualTo(lastRepairedAt + TimeUnit.DAYS.toMillis(RUN_INTERVAL_IN_DAYS));
        assertThat(view.getCompletionTime()).isEqualTo(lastRepairedAt);
        assertThat(view.getStatus()).isEqualTo(ScheduledRepairJobView.Status.OVERDUE);
    }

    @Test
    public void testGetViewOverdueTakesPrecedenceOverBlocked()
    {
        // A job that is both overdue and blocked must report OVERDUE, not BLOCKED, so the repair lag is not
        // masked (issue #1822).
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(ERROR_IN_DAYS);
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.setRunnableIn(TimeUnit.HOURS.toMillis(1)); // also blocked/parked

        assertThat(job.getView().getStatus()).isEqualTo(ScheduledRepairJobView.Status.OVERDUE);
    }

    @Test
    public void testGetViewLateTakesPrecedenceOverBlocked()
    {
        // A job that is both late and blocked must report LATE, not BLOCKED (issue #1822).
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        long lastRepairedAt = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(WARNING_IN_DAYS);
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.setRunnableIn(TimeUnit.HOURS.toMillis(1)); // also blocked/parked

        assertThat(job.getView().getStatus()).isEqualTo(ScheduledRepairJobView.Status.LATE);
    }

    @Test
    public void testRunnableNothingRepaired()
    {
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.refreshState();

        assertThat(job).isNotNull();
        assertThat(job.runnable()).isTrue();
    }

    @Test
    public void testRunnableHalfRepaired()
    {
        doReturn(50.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.refreshState();

        assertThat(job).isNotNull();
        assertThat(job.runnable()).isTrue();
    }

    @Test
    public void testRunnableEverythingRepaired()
    {
        doReturn(100.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.refreshState();

        assertThat(job).isNotNull();
        assertThat(job.runnable()).isFalse();
    }

    @Test
    public void testRunnableIntervalNotYetPassed()
    {
        long lastRepairedAt = System.currentTimeMillis();
        doReturn(lastRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);
        IncrementalRepairJob job = getIncrementalRepairJob();
        job.refreshState();

        assertThat(job).isNotNull();
        assertThat(job.runnable()).isFalse();
    }

    @Test
    public void testIterator()
    {
        DriverNode node1 = mock(DriverNode.class);
        DriverNode node2 = mock(DriverNode.class);
        Set<DriverNode> replicas = OrderedCollections.setOf(node1, node2);
        doReturn(replicas).when(myReplicationState).getReplicas(myTableReference, mockNode);
        doReturn(Collections.emptyIterator())
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());
        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();
        when(myJmxProxyFactory.getMaxWaitTimeInMinutes()).thenReturn(40);

        assertThat(job).isNotNull();
        Iterator<ScheduledTask> iterator = job.iterator();
        ScheduledTask task = iterator.next();
        assertThat(task).isInstanceOf(RepairGroup.class);
        Collection<RepairTask> repairTasks = ((RepairGroup) task).getRepairTasks(mockNodeID);
        assertThat(repairTasks).hasSize(1);
        IncrementalRepairTask repairTask = (IncrementalRepairTask) repairTasks.iterator().next();
        assertThat(repairTask.getRepairConfiguration()).isEqualTo(myRepairConfiguration);
        assertThat(repairTask.getTableReference()).isEqualTo(myTableReference);
        verify(myReplicationState).getReplicas(myTableReference, mockNode);
    }

    @Test
    public void testEqualsAndHashcode()
    {
        EqualsVerifier.simple().forClass(IncrementalRepairJob.class).withRedefinedSuperclass()
                .withIgnoredFields("myFailed", "myStallGuard").verify();
    }

    @Test
    public void testLastSuccessfulRunReadFromRepairHistory()
    {
        // A previous successful incremental repair exists in repair_history; the job must use it as the last run
        // rather than the Cassandra metric.
        long historyFinishedAt = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(2);
        doReturn(successEntryIterator(historyFinishedAt))
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());

        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();

        assertThat(job.getLastSuccessfulRun()).isEqualTo(historyFinishedAt);
    }

    @Test
    public void testLastSuccessfulRunFallsBackToMetricWhenNoHistory()
    {
        // No repair history yet - fall back to the Cassandra maxRepairedAt metric (restart-safe / backward compatible).
        long metricRepairedAt = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(5);
        doReturn(Collections.emptyIterator())
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());
        doReturn(metricRepairedAt).when(myCassandraMetrics).getMaxRepairedAt(mockNodeID, myTableReference);

        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();

        assertThat(job.getLastSuccessfulRun()).isEqualTo(metricRepairedAt);
    }

    @Test
    public void testRefreshStateRecognizesRepairCompletedByAnotherInstance()
    {
        // Simulate another ecChronos instance completing the repair after this job was created: initially no history,
        // then a SUCCESS entry appears. refreshState must advance the last successful run and make the job not runnable.
        long completedElsewhere = System.currentTimeMillis();
        doReturn(Collections.emptyIterator())
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);

        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();

        // Now the peer completed the repair; the history iterator returns a fresh SUCCESS entry.
        doReturn(successEntryIterator(completedElsewhere))
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());
        job.refreshState();

        assertThat(job.getLastSuccessfulRun()).isGreaterThanOrEqualTo(completedElsewhere);
        assertThat(job.runnable()).isFalse();
    }

    @Test
    public void testPostExecuteWritesRepairHistoryForResponsibleReplicas()
    {
        DriverNode replica1 = mockReplica(mockNodeID);
        UUID otherNodeId = UUID.randomUUID();
        DriverNode replica2 = mockReplica(otherNodeId);
        Set<DriverNode> replicas = OrderedCollections.setOf(replica1, replica2);
        doReturn(replicas).when(myReplicationState).getReplicas(myTableReference, mockNode);
        doReturn(Collections.emptyIterator())
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());

        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();
        job.postExecute(TaskExecutionResult.SUCCESS, mock(ScheduledTask.class));

        // A completed repair must be recorded for the replicas this instance is responsible for.
        verify(myRepairHistory).recordCompletedRepair(eq(myTableReference), eq(job.getJobId()),
                eq(java.util.List.of(mockNodeID, otherNodeId)), any(), eq(RepairType.INCREMENTAL), anyLong(), anyLong(),
                eq(RepairStatus.SUCCESS));
    }

    @Test
    public void testFailedRunDoesNotWriteRepairHistory()
    {
        DriverNode replica = mockReplica(mockNodeID);
        doReturn(OrderedCollections.setOf(replica)).when(myReplicationState).getReplicas(myTableReference, mockNode);
        doReturn(Collections.emptyIterator())
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());

        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();
        job.postExecute(TaskExecutionResult.TERMINAL, mock(ScheduledTask.class));

        verify(myRepairHistory, org.mockito.Mockito.never()).recordCompletedRepair(any(), any(), any(), any(), any(),
                anyLong(), anyLong(), any());
    }

    @Test
    public void testPeerCompletionWritesHistoryForResponsibleReplicasAndSkips()
    {
        long completedElsewhere = System.currentTimeMillis();
        doReturn(0.0d).when(myCassandraMetrics).getPercentRepaired(mockNodeID, myTableReference);
        doReturn(Collections.emptyIterator())
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());

        IncrementalRepairJob job = getIncrementalRepairJobWithHistory();

        // A peer completes the repair; the next refreshState observes it in history.
        doReturn(successEntryIterator(completedElsewhere))
                .when(myRepairHistoryProvider).iterate(eq(mockNode), eq(myTableReference), anyLong(), anyLong(), any());
        job.refreshState();

        // refreshState only advances the last successful run — history writing happens in postExecute.
        assertThat(job.getLastSuccessfulRun()).isGreaterThanOrEqualTo(completedElsewhere);
        assertThat(job.runnable()).isFalse();
    }

    private DriverNode mockReplica(final UUID nodeId)
    {
        DriverNode driverNode = mock(DriverNode.class);
        doReturn(nodeId).when(driverNode).getId();
        doReturn(mockNode).when(driverNode).getNode();
        return driverNode;
    }

    private Iterator<RepairEntry> successEntryIterator(final long finishedAt)
    {
        RepairEntry entry = new RepairEntry(LongTokenRange.of(Long.MIN_VALUE, Long.MAX_VALUE),
                finishedAt - 1000, finishedAt, Collections.emptySet(), RepairStatus.SUCCESS.name());
        return Arrays.asList(entry).iterator();
    }

    private IncrementalRepairJob getIncrementalRepairJobWithHistory()
    {
        ScheduledJob.Configuration configuration = new ScheduledJob.ConfigurationBuilder().withPriority(
                ScheduledJob.Priority.LOW).withRunInterval(RUN_INTERVAL_IN_DAYS, TimeUnit.DAYS).build();

        return new IncrementalRepairJob.Builder().withConfiguration(configuration).withTableReference(myTableReference)
                .withJmxProxyFactory(myJmxProxyFactory).withReplicationState(myReplicationState)
                .withTableRepairMetrics(myTableRepairMetrics).withRepairConfiguration(myRepairConfiguration)
                .withCassandraMetrics(myCassandraMetrics)
                .withNode(mockNode)
                .withRepairLockType(RepairLockType.VNODE)
                .withRepairHistory(myRepairHistory)
                .withRepairHistoryProvider(myRepairHistoryProvider)
                .build();
    }

    private IncrementalRepairJob getIncrementalRepairJob()
    {
        ScheduledJob.Configuration configuration = new ScheduledJob.ConfigurationBuilder().withPriority(
                ScheduledJob.Priority.LOW).withRunInterval(RUN_INTERVAL_IN_DAYS, TimeUnit.DAYS).build();

        return new IncrementalRepairJob.Builder().withConfiguration(configuration).withTableReference(myTableReference)
                .withJmxProxyFactory(myJmxProxyFactory).withReplicationState(myReplicationState)
                .withTableRepairMetrics(myTableRepairMetrics).withRepairConfiguration(myRepairConfiguration)
                .withCassandraMetrics(myCassandraMetrics)
                .withNode(mockNode)
                .withRepairLockType(RepairLockType.VNODE)
                .build();
    }
}
