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

import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.incremental.IncrementalRepairTask;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession.DataCenterSelector;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession.SingleSessionRepairTask;
import com.ericsson.bss.cassandra.ecchronos.core.impl.metrics.CassandraMetrics;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.vnode.VnodeRepairTask;
import com.ericsson.bss.cassandra.ecchronos.core.impl.table.TimeBasedRunPolicy;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxyFactory;
import com.ericsson.bss.cassandra.ecchronos.core.locks.LockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairLockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResource;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResourceFactory;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledTask;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.TaskExecutionResult;
import com.ericsson.bss.cassandra.ecchronos.core.state.LongTokenRange;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistory;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicaRepairGroup;
import com.ericsson.bss.cassandra.ecchronos.core.state.TokenSubRangeUtil;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairMetrics;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairPolicy;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.LockException;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.ScheduledJobException;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.TransientRepairException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class used to construct repair groups.
 */
public class RepairGroup extends ScheduledTask
{
    private static final Logger LOG = LoggerFactory.getLogger(RepairGroup.class);
    private static final String LOCK_METADATA_KEYSPACE = "keyspace";
    private static final String LOCK_METADATA_TABLE = "table";
    private static final DataCenterSelector DEFAULT_DATA_CENTER_SELECTOR = new DataCenterSelector();

    private final TableReference myTableReference;
    private final RepairHistory myRepairHistory;
    private final RepairConfiguration myRepairConfiguration;
    private final ReplicaRepairGroup myReplicaRepairGroup;
    private final Set<String> myDataCenters;
    private final DistributedJmxProxyFactory myJmxProxyFactory;
    private final TableRepairMetrics myTableRepairMetrics;
    private final List<TableRepairPolicy> myRepairPolicies;
    private final BigInteger myTokensPerRepair;
    private final UUID myJobId;
    private final Node myNode;
    private final RepairLockFactory myRepairLockFactory;
    private final RepairResourceFactory myRepairResourceFactory;
    private final TimeBasedRunPolicy myTimeBasedRunPolicy;
    private final CassandraMetrics myCassandraMetrics;

    /**
     * Constructs an IncrementalRepairTask for a specific node and table.
     *
     * @param priority the priority for job creation.
     * @param builder the Builder to construct RepairGroup.
     */
    public RepairGroup(final int priority, final Builder builder)
    {
        super(priority);
        myTableReference = Preconditions
                .checkNotNull(builder.myTableReference, "Table reference must be set");

        myRepairConfiguration = Preconditions
                .checkNotNull(builder.myRepairConfiguration, "Repair configuration must be set");
        myJmxProxyFactory = Preconditions
                .checkNotNull(builder.myJmxProxyFactory, "Jmx proxy factory must be set");
        myTableRepairMetrics = Preconditions
                .checkNotNull(builder.myTableRepairMetrics, "Table repair metrics must be set");
        myRepairPolicies = new ArrayList<>(Preconditions
                .checkNotNull(builder.myRepairPolicies, "Repair policies must be set"));
        myRepairLockFactory = Preconditions
                .checkNotNull(builder.myRepairLockFactory, "Repair lock factory must be set");
        myRepairResourceFactory = Preconditions
                .checkNotNull(builder.myRepairResourceFactory, "Repair resource factory must be set");
        myTimeBasedRunPolicy = builder.myTimeBasedRunPolicy;
        myCassandraMetrics = builder.myCassandraMetrics;
        myRepairHistory = Preconditions
                    .checkNotNull(builder.myRepairHistory, "Repair History must be set");
        myNode = Preconditions
                    .checkNotNull(builder.myNode, "Node must be set");
        ReplicaRepairGroup replicaRepairGroup = copyReplicaRepairGroup(Preconditions
                .checkNotNull(builder.myReplicaRepairGroup, "Replica repair group must be set"));
        // Selected once, here: the locks of the repair, the participants and the repair command must all be for the
        // same datacenters, and the locks are taken before the command is made.
        Optional<Set<String>> dataCenters = selectDataCenters(builder, replicaRepairGroup);
        myDataCenters = dataCenters.orElse(Collections.emptySet());
        myReplicaRepairGroup = dataCenters.map(selected -> restrictTo(replicaRepairGroup, selected))
                .orElse(replicaRepairGroup);
        myTokensPerRepair = switch (myRepairConfiguration.getRepairType())
        {
            case VNODE -> Preconditions.checkNotNull(builder.myTokensPerRepair, "Tokens per repair must be set");
            case PARALLEL_VNODE, INCREMENTAL, PRIMARY_RANGE, ALL_REPLICATED_RANGES -> null;
        };
        myJobId = Preconditions
                .checkNotNull(builder.myJobId, "Job id must be set");
    }

    /**
     * Executes the repair tasks this repair group is responsible for.
     * <p>
     * Returns {@link TaskExecutionResult#SUCCESS} if all tasks completed, {@link TaskExecutionResult#RETRYABLE} for
     * a transient failure (JMX/connection issue, repair session failing to start, or stopped by run policy —
     * "will continue later"), and {@link TaskExecutionResult#TERMINAL} for a terminal failure such as Cassandra
     * reporting failed ranges or lost notifications.
     *
     * @param nodeID the node to run on.
     * @return the task execution result.
     */
    @Override
    public TaskExecutionResult execute(final UUID nodeID)
    {
        LOG.debug("Table {} running repair job {}", myTableReference, myReplicaRepairGroup);
        TaskExecutionResult result = TaskExecutionResult.SUCCESS;
        Collection<RepairTask> tasks = getRepairTasks(nodeID);
        try
        {
            for (RepairTask repairTask : tasks)
            {
                if (!shouldContinue())
                {
                    LOG.info("Repair of {} was stopped by policy, will continue later", this);
                    result = TaskExecutionResult.RETRYABLE;
                    break;
                }
                try
                {
                    repairTask.execute();
                }
                catch (TransientRepairException e)
                {
                    LOG.warn("Encountered transient issue when running repair task {}", repairTask, e);
                    result = TaskExecutionResult.RETRYABLE;
                    if (e.getCause() instanceof InterruptedException)
                    {
                        LOG.info("{} thread was interrupted", this);
                        break;
                    }
                }
                catch (ScheduledJobException e)
                {
                    LOG.warn("Encountered issue when running repair task {}", repairTask, e);
                    result = TaskExecutionResult.TERMINAL;
                    if (e.getCause() instanceof InterruptedException)
                    {
                        LOG.info("{} thread was interrupted", this);
                        break;
                    }
                }
            }
        }
        finally
        {
            tasks.forEach(RepairTask::cleanup);
        }

        return result;
    }

    private boolean shouldContinue()
    {
        return myRepairPolicies.stream().allMatch(repairPolicy -> repairPolicy.shouldRun(myTableReference, myNode));
    }

    /**
     * Get lock for the keyspace and table.
     *
     * @param lockFactory The lock factory to use.
     * @param nodeId The node identifier for the lock.
     * @return LockFactory.DistributedLock
     * @throws LockException Lock factory unable to get a lock.
     */
    @Override
    public LockFactory.DistributedLock getLock(final LockFactory lockFactory, final UUID nodeId) throws LockException
    {
        Map<String, String> metadata = getLockMetadata();
        Set<RepairResource> repairResources = getRepairResources();
        return myRepairLockFactory.getLock(lockFactory, repairResources, metadata, myPriority, nodeId);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Set<RepairResource> getRepairResources()
    {
        return myRepairResourceFactory.getRepairResources(myReplicaRepairGroup);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Map<String, String> getLockMetadata()
    {
        Map<String, String> metadata = new HashMap<>();
        metadata.put(LOCK_METADATA_KEYSPACE, myTableReference.getKeyspace());
        metadata.put(LOCK_METADATA_TABLE, myTableReference.getTable());
        return metadata;
    }

    /**
     * String representation.
     *
     * @return String
     */
    @Override
    public String toString()
    {
        return String.format("%s repair group of %s", myRepairConfiguration.getRepairType(), myTableReference);
    }

    /**
     * Get repair tasks.
     *
     * @param nodeID the Node id.
     * @return a Collection of RepairTask
     */
    @VisibleForTesting
    public Collection<RepairTask> getRepairTasks(final UUID nodeID)
    {
        return switch (myRepairConfiguration.getRepairType())
        {
            case INCREMENTAL -> createIncrementalRepairTasks(nodeID);
            case VNODE -> createVnodeRepairTasks();
            case PARALLEL_VNODE -> createParallelVnodeRepairTasks();
            case PRIMARY_RANGE, ALL_REPLICATED_RANGES ->
                    createSingleSessionRepairTasks(myRepairConfiguration.getRepairType(), nodeID);
        };
    }

    private Collection<RepairTask> createSingleSessionRepairTasks(final RepairType repairType, final UUID nodeID)
    {
        Collection<RepairTask> tasks = new ArrayList<>();
        Set<DriverNode> participants = myReplicaRepairGroup.replicas() != null
                ? new HashSet<>(myReplicaRepairGroup.replicas()) : Set.of();
        tasks.add(new SingleSessionRepairTask(
                repairType,
                nodeID,
                myJmxProxyFactory,
                myTableReference,
                myRepairConfiguration,
                myTableRepairMetrics,
                myRepairHistory,
                myNode,
                myJobId,
                participants,
                myDataCenters));
        return tasks;
    }

    private Collection<RepairTask> createIncrementalRepairTasks(final UUID nodeID)
    {
        Collection<RepairTask> tasks = new ArrayList<>();
        Set<DriverNode> replicas = myReplicaRepairGroup.replicas() != null
                ? new HashSet<>(myReplicaRepairGroup.replicas()) : Set.of();
        tasks.add(new IncrementalRepairTask(
                nodeID,
                myJmxProxyFactory,
                myTableReference,
                myRepairConfiguration,
                myTableRepairMetrics,
                myRepairHistory,
                myNode,
                myJobId,
                replicas,
                myCassandraMetrics));
        return tasks;
    }

    private Collection<RepairTask> createVnodeRepairTasks()
    {
        Collection<RepairTask> tasks = new ArrayList<>();
        Set<DriverNode> replicas = filterParticipants(myReplicaRepairGroup.replicas(), myTableReference);

        for (LongTokenRange range : myReplicaRepairGroup)
        {
            for (LongTokenRange subRange : new TokenSubRangeUtil(range).generateSubRanges(myTokensPerRepair))
            {
                tasks.add(new VnodeRepairTask(myNode, myJmxProxyFactory, myTableReference, myRepairConfiguration,
                        myTableRepairMetrics, myRepairHistory, Collections.singleton(subRange),
                        replicas, myJobId));
            }
        }
        return tasks;
    }

    private Collection<RepairTask> createParallelVnodeRepairTasks()
    {
        Collection<RepairTask> tasks = new ArrayList<>();
        Set<DriverNode> replicas = filterParticipants(myReplicaRepairGroup.replicas(), myTableReference);
        Set<LongTokenRange> combinedRanges = new LinkedHashSet<>();
        myReplicaRepairGroup.iterator().forEachRemaining(combinedRanges::add);
        tasks.add(new VnodeRepairTask(myNode, myJmxProxyFactory, myTableReference, myRepairConfiguration,
                myTableRepairMetrics, myRepairHistory, combinedRanges,
                replicas, myJobId));
        return tasks;
    }

    private Set<DriverNode> filterParticipants(final Set<DriverNode> participants, final TableReference tableReference)
    {
        if (myTimeBasedRunPolicy == null)
        {
            return new HashSet<>(participants);
        }
        Set<DriverNode> allowedParticipants = new HashSet<>();
        for (DriverNode node: participants)
        {
            if (node.getId().equals(myNode.getHostId()) || myTimeBasedRunPolicy.shouldRun(tableReference, node.getNode()))
            {
                allowedParticipants.add(node);
            }
        }
        return allowedParticipants;
    }

    /**
     * The datacenters a repair involves, if the repair configuration restricts them, which only a repair of type
     * ALL_REPLICATED_RANGES can be. Includes the datacenter of the node that runs the repair.
     */
    private static Optional<Set<String>> selectDataCenters(final Builder builder, final ReplicaRepairGroup group)
    {
        if (builder.myRepairConfiguration.getRepairType() != RepairType.ALL_REPLICATED_RANGES
                || group.replicas() == null)
        {
            return Optional.empty();
        }
        if (!builder.myRepairConfiguration.isDataCenterRestricted())
        {
            return Optional.empty();
        }
        String localDataCenter = builder.myNode.getDatacenter();
        if (localDataCenter == null)
        {
            // Not guessed: all datacenters would repair more than the configuration asks for.
            throw new IllegalStateException(String.format(
                    "The datacenter of node %s is not known, so the datacenters to repair %s with cannot be selected",
                    builder.myNode.getHostId(), builder.myTableReference));
        }
        Optional<Set<String>> selected = builder.myDataCenterSelector.select(localDataCenter,
                group.getDataCenters(), builder.myRepairConfiguration);
        selected.ifPresent(dataCenters -> LOG.debug("Repair of {} involves datacenters {}",
                builder.myTableReference, dataCenters));
        return selected;
    }

    /**
     * The replicas of a replica repair group in the given datacenters. The locks and the participants of a repair
     * are taken from the replicas, so a repair only locks the datacenters it involves.
     */
    private static ReplicaRepairGroup restrictTo(final ReplicaRepairGroup group, final Set<String> dataCenters)
    {
        Set<DriverNode> replicas = new HashSet<>();
        for (DriverNode replica : group.replicas())
        {
            if (dataCenters.contains(replica.getDatacenter()))
            {
                replicas.add(replica);
            }
        }
        return new ReplicaRepairGroup(replicas, group.vnodes(), group.lastCompletedAt());
    }

    private static ReplicaRepairGroup copyReplicaRepairGroup(final ReplicaRepairGroup original)
    {
        return new ReplicaRepairGroup(
                original.replicas() != null ? new HashSet<>(original.replicas()) : null,
                original.vnodes() != null ? new ArrayList<>(original.vnodes()) : null,
                original.lastCompletedAt());
    }

    /**
     * Create instance of Builder to construct RepairGroup.
     *
     * @return Builder
     */
    public static Builder newBuilder()
    {
        return new Builder();
    }

    /**
     * Builder used to construct RepairGroup.
     */
    public static class Builder
    {
        private TableReference myTableReference;
        private RepairConfiguration myRepairConfiguration;
        private ReplicaRepairGroup myReplicaRepairGroup;
        private DistributedJmxProxyFactory myJmxProxyFactory;
        private TableRepairMetrics myTableRepairMetrics;
        private List<TableRepairPolicy> myRepairPolicies = new ArrayList<>();
        private BigInteger myTokensPerRepair = LongTokenRange.FULL_RANGE;
        private RepairHistory myRepairHistory;
        private Node myNode;
        private UUID myJobId;
        private RepairLockFactory myRepairLockFactory;
        private RepairResourceFactory myRepairResourceFactory;
        private TimeBasedRunPolicy myTimeBasedRunPolicy;
        private CassandraMetrics myCassandraMetrics;
        private DataCenterSelector myDataCenterSelector = DEFAULT_DATA_CENTER_SELECTOR;

        /**
         * Default constructor.
         */
        public Builder()
        {
            // Default constructor
        }

        /**
         * Build with repair lock factory.
         *
         * @param repairLockFactory Repair lock factory.
         * @return Builder
         */
        public Builder withRepairLockFactory(final RepairLockFactory repairLockFactory)
        {
            myRepairLockFactory = repairLockFactory;
            return this;
        }

        /**
         * Build with repair resource factory.
         *
         * @param repairResourceFactory Repair resource factory.
         * @return Builder
         */
        public Builder withRepairResourceFactory(final RepairResourceFactory repairResourceFactory)
        {
            myRepairResourceFactory = repairResourceFactory;
            return this;
        }

        /**
         * Build with table reference.
         *
         * @param tableReference Table reference.
         * @return Builder
         */
        public Builder withTableReference(final TableReference tableReference)
        {
            myTableReference = tableReference;
            return this;
        }

        /**
         * Build with repair configuration.
         *
         * @param repairConfiguration Repair configuration.
         * @return Builder
         */
        public Builder withRepairConfiguration(final RepairConfiguration repairConfiguration)
        {
            myRepairConfiguration = repairConfiguration;
            return this;
        }

        /**
         * Build with replica repair group.
         *
         * @param replicaRepairGroup Replica repair group.
         * @return Builder
         */
        public Builder withReplicaRepairGroup(final ReplicaRepairGroup replicaRepairGroup)
        {
            myReplicaRepairGroup = replicaRepairGroup;
            return this;
        }

        /**
         * Build with JMX proxy factory.
         *
         * @param jmxProxyFactory JMX proxy factory.
         * @return Builder
         */
        public Builder withJmxProxyFactory(final DistributedJmxProxyFactory jmxProxyFactory)
        {
            myJmxProxyFactory = jmxProxyFactory;
            return this;
        }

        /**
         * Build with table repair metrics.
         *
         * @param tableRepairMetrics Table repair metrics.
         * @return Builder
         */
        public Builder withTableRepairMetrics(final TableRepairMetrics tableRepairMetrics)
        {
            myTableRepairMetrics = tableRepairMetrics;
            return this;
        }

        /**
         * Build with repair policies.
         *
         * @param repairPolicies Repair policies.
         * @return Builder
         */
        public Builder withRepairPolicies(final List<TableRepairPolicy> repairPolicies)
        {
            myRepairPolicies = repairPolicies;
            return this;
        }

        /**
         * Build with tokens per repair.
         *
         * @param tokensPerRepair Tokens per repair.
         * @return Builder
         */
        public Builder withTokensPerRepair(final BigInteger tokensPerRepair)
        {
            myTokensPerRepair = tokensPerRepair;
            return this;
        }

        /**
         * Build with repair history.
         *
         * @param repairHistory Repair history.
         * @return Builder
         */
        public Builder withRepairHistory(final RepairHistory repairHistory)
        {
            myRepairHistory = repairHistory;
            return this;
        }

        /**
         * Build with job id.
         *
         * @param jobId Job id.
         * @return Builder
         */
        public Builder withJobId(final UUID jobId)
        {
            myJobId = jobId;
            return this;
        }

        /**
         * Build with the selector of the datacenters a repair of type ALL_REPLICATED_RANGES involves, when they are
         * restricted by the repair configuration. Every group makes its own selection with it.
         *
         * @param dataCenterSelector the selector.
         * @return Builder
         */
        public Builder withDataCenterSelector(final DataCenterSelector dataCenterSelector)
        {
            myDataCenterSelector = dataCenterSelector;
            return this;
        }

        /**
         * Build with node.
         *
         * @param node node.
         * @return Builder
         */
        public Builder withNode(final Node node)
        {
            myNode = node;
            return this;
        }

        /**
         * Build with TimeBasedRunPolicy.
         *
         * @param timeBasedRunPolicy TimeBasedRunPolicy.
         * @return Builder
         */
        public Builder withTimeBasedRunPolicy(final TimeBasedRunPolicy timeBasedRunPolicy)
        {
            myTimeBasedRunPolicy = timeBasedRunPolicy;
            return this;
        }

        /**
         * Build with Cassandra metrics used to confirm an incremental repair advanced the repaired state
         * (issue #1812). Optional; when not set the confirmation is skipped.
         *
         * @param cassandraMetrics the Cassandra metrics.
         * @return Builder
         */
        public Builder withCassandraMetrics(final CassandraMetrics cassandraMetrics)
        {
            myCassandraMetrics = cassandraMetrics;
            return this;
        }

        /**
         * Build repair group.
         *
         * @param priority The priority.
         * @return RepairGroup
         */
        public RepairGroup build(final int priority)
        {
            return new RepairGroup(priority, this);
        }
    }
}

