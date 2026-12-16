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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.vnode;

import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.RepairTask;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxy;
import com.ericsson.bss.cassandra.ecchronos.core.jmx.DistributedJmxProxyFactory;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairOptions;
import com.ericsson.bss.cassandra.ecchronos.core.state.LongTokenRange;
import com.ericsson.bss.cassandra.ecchronos.core.state.RepairHistory;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableRepairMetrics;
import com.ericsson.bss.cassandra.ecchronos.data.repairhistory.RepairHistoryService;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairStatus;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.ScheduledJobException;
import com.ericsson.bss.cassandra.ecchronos.utils.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

/**
 * A repair task that performs vnode-based repair on a set of token ranges for a specific table.
 * It tracks repair sessions per token range and verifies that all ranges are repaired successfully.
 */
public class VnodeRepairTask extends RepairTask
{
    private static final Logger LOG = LoggerFactory.getLogger(VnodeRepairTask.class);
    private final ConcurrentMap<LongTokenRange, RepairHistoryService.RepairSession> myRepairSessions =
            new ConcurrentHashMap<>();
    private final Set<LongTokenRange> myTokenRanges;
    private final Set<DriverNode> myReplicas;
    private volatile Set<LongTokenRange> myUnknownRanges;

    /**
     * Constructs a new VnodeRepairTask.
     *
     * @param currentNode the current Cassandra node.
     * @param jmxProxyFactory the factory for creating JMX proxy connections.
     * @param tableReference the reference to the table being repaired.
     * @param repairConfiguration the repair configuration settings.
     * @param tableRepairMetrics the metrics collector for table repairs.
     * @param repairHistory the repair history tracker.
     * @param tokenRanges the set of token ranges to repair.
     * @param replicas the set of replica nodes participating in the repair.
     * @param jobId the unique identifier of the repair job.
     */
    public VnodeRepairTask(final Node currentNode, final DistributedJmxProxyFactory jmxProxyFactory,
            final TableReference tableReference,
            final RepairConfiguration repairConfiguration, final TableRepairMetrics tableRepairMetrics,
            final RepairHistory repairHistory, final Set<LongTokenRange> tokenRanges, final Set<DriverNode> replicas,
            final UUID jobId)
    {
        super(currentNode.getHostId(), jmxProxyFactory, tableReference, repairConfiguration, tableRepairMetrics, jmxProxyFactory.getMaxWaitTimeInMinutes());
        myTokenRanges = Objects.requireNonNull(tokenRanges, "Token ranges must be set");
        myReplicas = Objects.requireNonNull(replicas, "Replicas must be set");
        for (LongTokenRange range : myTokenRanges)
        {
            myRepairSessions.put(range, repairHistory.newSession(currentNode, tableReference, jobId, range,
                    myReplicas, repairConfiguration.getRepairType()));
        }
    }

    @Override
    protected final void onExecute()
    {
        myRepairSessions.values().forEach(RepairHistoryService.RepairSession::start);
    }

    @Override
    protected final void onFinish(final RepairStatus repairStatus)
    {
        if (repairStatus.equals(RepairStatus.FAILED))
        {
            Set<LongTokenRange> unrepairedRanges = new HashSet<>();
            if (myUnknownRanges != null)
            {
                unrepairedRanges.addAll(myUnknownRanges);
            }
            unrepairedRanges.addAll(getFailedRanges());
            LOG.warn("Unable to repair '{}', affected ranges: '{}'", this, unrepairedRanges);
        }
        myRepairSessions.values().forEach(rs -> rs.finish(repairStatus));
        myRepairSessions.clear();
    }

    @Override
    protected final void verifyRepair(final DistributedJmxProxy proxy) throws ScheduledJobException
    {
        Set<LongTokenRange> completedRanges = new HashSet<>(getFailedRanges());
        completedRanges.addAll(getSuccessfulRanges());
        Set<LongTokenRange> unknownRanges = new LinkedHashSet<>(myTokenRanges);
        unknownRanges.removeAll(completedRanges);
        if (!unknownRanges.isEmpty())
        {
            LOG.debug("Unknown ranges: {}", unknownRanges);
            LOG.debug("Completed ranges: {}", completedRanges);
            myUnknownRanges = Collections.unmodifiableSet(unknownRanges);
            // A lost/absent per-range notification means a session for one of this repair's ranges might still be
            // lingering. Terminate on the node that ran this repair only, rather than cluster-wide across every
            // managed node, to bound the blast radius on unrelated concurrent repairs.
            proxy.forceTerminateAllRepairSessionsInSpecificNode(getNodeID());
            throw new ScheduledJobException(String.format("Unknown status of some ranges for %s", this));
        }
        super.verifyRepair(proxy);
    }

    @Override
    protected final Map<String, String> getOptions()
    {
        Map<String, String> options = new HashMap<>();
        options.put(RepairOptions.PARALLELISM_KEY, getRepairConfiguration().getRepairParallelism().getName());
        options.put(RepairOptions.PRIMARY_RANGE_KEY, Boolean.toString(false));
        options.put(RepairOptions.COLUMNFAMILIES_KEY, getTableReference().getTable());
        options.put(RepairOptions.INCREMENTAL_KEY, Boolean.toString(false));
        options.put(RepairOptions.UNREPLICATED_KEY, Boolean.toString(true));

        StringBuilder rangesStringBuilder = new StringBuilder();
        for (LongTokenRange range : myTokenRanges)
        {
            rangesStringBuilder.append(range.start).append(':').append(range.end).append(',');
        }
        options.put(RepairOptions.RANGES_KEY, rangesStringBuilder.toString());
        String replicasString = myReplicas.stream().map(host -> host.getPublicAddress().getHostAddress())
                .collect(Collectors.joining(","));
        options.put(RepairOptions.HOSTS_KEY, replicasString);
        return options;
    }

    @Override
    protected final void onRangeFinished(final LongTokenRange range, final RepairStatus repairStatus)
    {
        super.onRangeFinished(range, repairStatus);
        RepairHistoryService.RepairSession repairSession = myRepairSessions.remove(range);
        if (repairSession == null)
        {
            LOG.error("{}: Finished range {} - but not included in the known repair sessions {}, all ranges are {}",
                    this,
                    range,
                    myRepairSessions.keySet(),
                    myTokenRanges);
        }
        else
        {
            repairSession.finish(repairStatus);
        }
    }

    /**
     * String representation.
     *
     * @return String
     */
    @Override
    public String toString()
    {
        return String.format("Vnode repairTask of %s", getTableReference());
    }

    @VisibleForTesting
    final Collection<LongTokenRange> getUnknownRanges()
    {
        return myUnknownRanges;
    }

    /**
     * Returns the set of token ranges this task is responsible for repairing.
     *
     * @return a copy of the token ranges.
     */
    @VisibleForTesting
    public final Set<LongTokenRange> getTokenRanges()
    {
        return new LinkedHashSet<>(myTokenRanges);
    }

    /**
     * Returns the set of replica nodes participating in this repair task.
     *
     * @return a copy of the replica nodes.
     */
    @VisibleForTesting
    public final Set<DriverNode> getReplicas()
    {
        return new HashSet<>(myReplicas);
    }
}

