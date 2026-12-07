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

import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.RepairLockType;
import com.ericsson.bss.cassandra.ecchronos.core.impl.metrics.CassandraMetrics;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.IncrementalOnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.OnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.OnDemandStatus;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.OngoingJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.SingleSessionOnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.VnodeOnDemandRepairJob;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession.ReplicatedRangesCoverage;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxyFactory;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.DataCenterSelection;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistory;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicationState;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairMetrics;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;

import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;

/**
 * Factory responsible for creating {@link OnDemandRepairJob} instances.
 */
public final class OnDemandRepairJobFactory
{
    private final DistributedJmxProxyFactory myJmxProxyFactory;
    private final TableRepairMetrics myTableRepairMetrics;
    private final ReplicationState myReplicationState;
    private final RepairLockType myRepairLockType;
    private final RepairHistory myRepairHistory;
    private final RepairConfiguration myRepairConfiguration;
    private final OnDemandStatus myOnDemandStatus;
    private final BiConsumer<UUID, UUID> myOnFinishedHook;
    private final CassandraMetrics myCassandraMetrics;
    private final int myRetryAttempts;
    private final long myRetryBackoffMs;
    private final Optional<ReplicatedRangesCoverage> myReplicatedRangesCoverage;

    private OnDemandRepairJobFactory(final Builder builder)
    {
        myJmxProxyFactory = builder.myJmxProxyFactory;
        myTableRepairMetrics = builder.myTableRepairMetrics;
        myReplicationState = builder.myReplicationState;
        myRepairLockType = builder.myRepairLockType;
        myRepairHistory = builder.myRepairHistory;
        myRepairConfiguration = builder.myRepairConfiguration;
        myOnDemandStatus = builder.myOnDemandStatus;
        myOnFinishedHook = builder.myOnFinishedHook;
        myCassandraMetrics = builder.myCassandraMetrics;
        myRetryAttempts = builder.myRetryAttempts;
        myRetryBackoffMs = builder.myRetryBackoffMs;
        myReplicatedRangesCoverage = Optional.ofNullable(builder.myOnDemandStatus)
                .map(status -> new ReplicatedRangesCoverage(builder.myReplicationState,
                        () -> status.getNodes().values()));
    }

    /**
     * Create an OnDemandRepairJob from an existing OngoingJob.
     *
     * @param ongoingJob The ongoing job to create a repair job for.
     * @return A new OnDemandRepairJob.
     */
    public OnDemandRepairJob createFromOngoingJob(final OngoingJob ongoingJob)
    {
        return createFromOngoingJob(ongoingJob, DataCenterSelection.none());
    }

    /**
     * Create an OnDemandRepairJob from an existing OngoingJob, with datacenters of its own.
     *
     * @param ongoingJob The ongoing job to create a repair job for.
     * @param dataCenters The datacenters that replace the ones of the repair configuration. Empty for none.
     * @return A new OnDemandRepairJob.
     */
    public OnDemandRepairJob createFromOngoingJob(final OngoingJob ongoingJob, final DataCenterSelection dataCenters)
    {
        Node node = getNodeByHostId(ongoingJob.getHostId());
        RepairConfiguration repairConfiguration = effectiveConfiguration(ongoingJob.getRepairType(), dataCenters);
        return switch (ongoingJob.getRepairType())
        {
            case INCREMENTAL -> createIncrementalJob(ongoingJob, node, repairConfiguration);
            case VNODE, PARALLEL_VNODE -> createVnodeJob(ongoingJob, node, repairConfiguration);
            case PRIMARY_RANGE, ALL_REPLICATED_RANGES -> createSingleSessionJob(ongoingJob, node, repairConfiguration);
        };
    }

    private OnDemandRepairJob createSingleSessionJob(
            final OngoingJob ongoingJob,
            final Node node,
            final RepairConfiguration repairConfiguration)
    {
        return new SingleSessionOnDemandRepairJob.Builder()
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withRepairLockType(myRepairLockType)
                .withOnFinished(id -> myOnFinishedHook.accept(id, ongoingJob.getHostId()))
                .withRepairConfiguration(repairConfiguration)
                .withReplicationState(myReplicationState)
                .withRepairHistory(myRepairHistory)
                .withOngoingJob(ongoingJob)
                .withNode(node)
                .withRetryAttempts(myRetryAttempts)
                .withRetryBackoffMs(myRetryBackoffMs)
                .build();
    }

    private OnDemandRepairJob createIncrementalJob(
            final OngoingJob ongoingJob,
            final Node node,
            final RepairConfiguration repairConfiguration)
    {
        return new IncrementalOnDemandRepairJob.Builder()
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withRepairLockType(myRepairLockType)
                .withOnFinished(id -> myOnFinishedHook.accept(id, ongoingJob.getHostId()))
                .withRepairConfiguration(repairConfiguration)
                .withReplicationState(myReplicationState)
                .withRepairHistory(myRepairHistory)
                .withCassandraMetrics(myCassandraMetrics)
                .withOngoingJob(ongoingJob)
                .withNode(node)
                .withRetryAttempts(myRetryAttempts)
                .withRetryBackoffMs(myRetryBackoffMs)
                .build();
    }

    private OnDemandRepairJob createVnodeJob(
            final OngoingJob ongoingJob,
            final Node node,
            final RepairConfiguration repairConfiguration)
    {
        return new VnodeOnDemandRepairJob.Builder()
                .withJmxProxyFactory(myJmxProxyFactory)
                .withTableRepairMetrics(myTableRepairMetrics)
                .withRepairLockType(myRepairLockType)
                .withOnFinished(id -> myOnFinishedHook.accept(id, ongoingJob.getHostId()))
                .withRepairConfiguration(repairConfiguration)
                .withRepairHistory(myRepairHistory)
                .withOngoingJob(ongoingJob)
                .withNode(node)
                .withRetryAttempts(myRetryAttempts)
                .withRetryBackoffMs(myRetryBackoffMs)
                .build();
    }

    /**
     * Create a new OngoingJob and return the corresponding OnDemandRepairJob.
     *
     * @param tableReference The table to repair.
     * @param isClusterWide Whether this is a cluster-wide job.
     * @param repairType The repair type.
     * @param hostId The host to run on.
     * @return A new OnDemandRepairJob.
     */
    public OnDemandRepairJob createNewJob(final TableReference tableReference,
                                          final boolean isClusterWide,
                                          final RepairType repairType,
                                          final UUID hostId)
    {
        return createNewJob(tableReference, isClusterWide, repairType, hostId, DataCenterSelection.none());
    }

    /**
     * Create a new OngoingJob and return the corresponding OnDemandRepairJob, with datacenters of its own.
     *
     * @param tableReference The table to repair.
     * @param isClusterWide Whether this is a cluster-wide job.
     * @param repairType The repair type.
     * @param hostId The host to run on.
     * @param dataCenters The datacenters that replace the ones of the repair configuration. Empty for none.
     * @return A new OnDemandRepairJob.
     * @throws IllegalArgumentException If datacenters are given for a repair type other than
     *         {@link RepairType#ALL_REPLICATED_RANGES}.
     */
    public OnDemandRepairJob createNewJob(final TableReference tableReference,
                                          final boolean isClusterWide,
                                          final RepairType repairType,
                                          final UUID hostId,
                                          final DataCenterSelection dataCenters)
    {
        if (!dataCenters.isEmpty() && repairType != RepairType.ALL_REPLICATED_RANGES)
        {
            throw new IllegalArgumentException("Datacenters can only be given to an " + RepairType.ALL_REPLICATED_RANGES
                    + " repair, not to " + repairType);
        }
        if (repairType == RepairType.ALL_REPLICATED_RANGES)
        {
            RepairConfiguration repairConfiguration = effectiveConfiguration(repairType, dataCenters);
            myReplicatedRangesCoverage.ifPresent(coverage ->
            {
                Node node = getNodeByHostId(hostId);
                coverage.warnIfUncovered(node, tableReference);
                coverage.warnIfDataCentersAreNotReplicatedTo(node, tableReference, repairConfiguration);
            });
        }
        OngoingJob ongoingJob = new OngoingJob.Builder()
                .withOnDemandStatus(myOnDemandStatus)
                .withTableReference(tableReference)
                .withReplicationState(myReplicationState)
                .withHostId(hostId)
                .withRepairType(repairType)
                .build();
        if (isClusterWide)
        {
            ongoingJob.startClusterWideJob(repairType);
        }
        return createFromOngoingJob(ongoingJob, dataCenters);
    }

    private RepairConfiguration effectiveConfiguration(final RepairType repairType,
                                                       final DataCenterSelection dataCenters)
    {
        return RepairConfiguration.newBuilder(myRepairConfiguration)
                .withRepairType(repairType)
                .withDataCenterOverride(dataCenters)
                .build();
    }

    private Node getNodeByHostId(final UUID hostId)
    {
        Node node = myOnDemandStatus.getNodes().get(hostId);
        if (node == null)
        {
            throw new NoSuchElementException("No node found with host ID: " + hostId);
        }
        return node;
    }

    /**
     * Create a new Builder instance.
     *
     * @return Builder
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Builder for constructing {@link OnDemandRepairJobFactory}.
     */
    public static final class Builder
    {
        private DistributedJmxProxyFactory myJmxProxyFactory;
        private TableRepairMetrics myTableRepairMetrics;
        private ReplicationState myReplicationState;
        private RepairLockType myRepairLockType;
        private RepairHistory myRepairHistory;
        private RepairConfiguration myRepairConfiguration;
        private OnDemandStatus myOnDemandStatus;
        private BiConsumer<UUID, UUID> myOnFinishedHook;
        private CassandraMetrics myCassandraMetrics;
        private int myRetryAttempts = OnDemandRepairJob.DEFAULT_RETRY_ATTEMPTS;
        private long myRetryBackoffMs = OnDemandRepairJob.DEFAULT_RETRY_BACKOFF_MS;

        /**
         * Default constructor.
         */
        public Builder()
        {
            // Default constructor
        }

        /**
         * Set the JMX proxy factory.
         *
         * @param jmxProxyFactory the JMX proxy factory.
         * @return this builder.
         */
        public Builder withJmxProxyFactory(final DistributedJmxProxyFactory jmxProxyFactory)
        {
            myJmxProxyFactory = jmxProxyFactory;
            return this;
        }

        /**
         * Set the table repair metrics.
         *
         * @param tableRepairMetrics the table repair metrics.
         * @return this builder.
         */
        public Builder withTableRepairMetrics(final TableRepairMetrics tableRepairMetrics)
        {
            myTableRepairMetrics = tableRepairMetrics;
            return this;
        }

        /**
         * Set the replication state.
         *
         * @param replicationState the replication state.
         * @return this builder.
         */
        public Builder withReplicationState(final ReplicationState replicationState)
        {
            myReplicationState = replicationState;
            return this;
        }

        /**
         * Set the repair lock type.
         *
         * @param repairLockType the repair lock type.
         * @return this builder.
         */
        public Builder withRepairLockType(final RepairLockType repairLockType)
        {
            myRepairLockType = repairLockType;
            return this;
        }

        /**
         * Set the repair history.
         *
         * @param repairHistory the repair history.
         * @return this builder.
         */
        public Builder withRepairHistory(final RepairHistory repairHistory)
        {
            myRepairHistory = repairHistory;
            return this;
        }

        /**
         * Set the repair configuration.
         *
         * @param repairConfiguration the repair configuration.
         * @return this builder.
         */
        public Builder withRepairConfiguration(final RepairConfiguration repairConfiguration)
        {
            myRepairConfiguration = repairConfiguration;
            return this;
        }

        /**
         * Set the on-demand status.
         *
         * @param onDemandStatus the on-demand status.
         * @return this builder.
         */
        public Builder withOnDemandStatus(final OnDemandStatus onDemandStatus)
        {
            myOnDemandStatus = onDemandStatus;
            return this;
        }

        /**
         * Set the on-finished hook.
         *
         * @param onFinishedHook the callback invoked when a job finishes.
         * @return this builder.
         */
        public Builder withOnFinishedHook(final BiConsumer<UUID, UUID> onFinishedHook)
        {
            myOnFinishedHook = onFinishedHook;
            return this;
        }

        /**
         * Set the Cassandra metrics used to confirm on-demand incremental repair advanced repaired state
         * (issue #1814). Optional; when not set the confirmation is skipped.
         *
         * @param cassandraMetrics the Cassandra metrics.
         * @return this builder.
         */
        public Builder withCassandraMetrics(final CassandraMetrics cassandraMetrics)
        {
            myCassandraMetrics = cassandraMetrics;
            return this;
        }

        /**
         * Sets the maximum number of attempts per on-demand repair task (1 = no retry).
         *
         * @param retryAttempts the maximum attempts per task.
         * @return this builder.
         */
        public Builder withRetryAttempts(final int retryAttempts)
        {
            myRetryAttempts = retryAttempts;
            return this;
        }

        /**
         * Sets the delay between retry attempts, in milliseconds.
         *
         * @param retryBackoffMs the backoff in milliseconds.
         * @return this builder.
         */
        public Builder withRetryBackoffMs(final long retryBackoffMs)
        {
            myRetryBackoffMs = retryBackoffMs;
            return this;
        }

        /**
         * Build the {@link OnDemandRepairJobFactory}.
         *
         * @return a new OnDemandRepairJobFactory instance.
         */
        public OnDemandRepairJobFactory build()
        {
            return new OnDemandRepairJobFactory(this);
        }
    }
}
