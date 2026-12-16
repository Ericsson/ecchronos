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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.state;

import com.ericsson.bss.cassandra.ecchronos.utils.collections.OrderedCollections;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.NodeResolver;
import com.ericsson.bss.cassandra.ecchronos.core.state.LongTokenRange;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicationState;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metadata.TokenMap;
import com.datastax.oss.driver.api.core.metadata.token.TokenRange;
import com.datastax.oss.driver.internal.core.metadata.token.Murmur3Token;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.ericsson.bss.cassandra.ecchronos.core.metadata.Metadata.quoteIfNeeded;

/**
 * Utility class to generate a token -&gt; replicas map for a specific table.
 */
public class ReplicationStateImpl implements ReplicationState
{
    private static final Logger LOG = LoggerFactory.getLogger(ReplicationStateImpl.class);

    private static final long CACHE_EXPIRE_MINUTES = 60;
    private static final int CACHE_MAX_SIZE = 1000;

    private static final Cache<String, Map<LongTokenRange, Set<DriverNode>>>
            KEYSPACE_REPLICATION_CACHE = Caffeine.newBuilder()
            .maximumSize(CACHE_MAX_SIZE)
            .expireAfterAccess(CACHE_EXPIRE_MINUTES, TimeUnit.MINUTES)
            .build();
    private static final Cache<String, Map<LongTokenRange, Set<DriverNode>>>
            CLUSTER_WIDE_KEYSPACE_REPLICATION_CACHE = Caffeine.newBuilder()
            .maximumSize(CACHE_MAX_SIZE)
            .expireAfterAccess(CACHE_EXPIRE_MINUTES, TimeUnit.MINUTES)
            .build();

    private final NodeResolver myNodeResolver;
    private final CqlSession mySession;

    /**
     * Constructs a ReplicationStateImpl.
     *
     * @param nodeResolver the node resolver for mapping IP addresses to driver nodes.
     * @param session the CQL session used to access cluster metadata.
     */
    public ReplicationStateImpl(final NodeResolver nodeResolver, final CqlSession session)
    {
        myNodeResolver = nodeResolver;
        mySession = session;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Set<DriverNode> getNodes(
            final TableReference tableReference,
            final LongTokenRange tokenRange,
            final Node currentNode)
    {
        String keyspace = tableReference.getKeyspace();

        Map<LongTokenRange, Set<DriverNode>> replication = maybeRenew(keyspace, currentNode);
        return getNodes(replication, tokenRange);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Set<DriverNode> getReplicas(
            final TableReference tableReference,
            final Node currentNode)
    {
        Map<LongTokenRange, Set<DriverNode>> tokens = getTokenRangeToReplicas(tableReference, currentNode);
        Set<DriverNode> allReplicas = new HashSet<>();
        for (Set<DriverNode> replicas : tokens.values())
        {
            allReplicas.addAll(replicas);
        }
        return OrderedCollections.setCopyOf(allReplicas);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Set<DriverNode> getNodesClusterWide(
            final TableReference tableReference,
            final LongTokenRange tokenRange,
            final Node currentNode)
    {
        String keyspace = tableReference.getKeyspace();

        Map<LongTokenRange, Set<DriverNode>> replication = maybeRenewClusterWide(keyspace, currentNode);
        return getNodes(replication, tokenRange);
    }

    private Set<DriverNode> getNodes(final Map<LongTokenRange, Set<DriverNode>> replication,
            final LongTokenRange tokenRange)
    {
        Set<DriverNode> nodes = replication.get(tokenRange);

        if (nodes == null)
        {
            for (Map.Entry<LongTokenRange, Set<DriverNode>> entry : replication.entrySet())
            {
                if (entry.getKey().isCovering(tokenRange))
                {
                    nodes = entry.getValue();
                    break;
                }
            }
        }

        return nodes;
    }

    /**
     * Get token ranges to replicas.
     *
     * @param tableReference
     *            The table used to calculate the proper replication.
     * @param currentNode The node to calculate the replication for.
     * @return Nodes and their ranges
     */
    @Override
    public Map<LongTokenRange, Set<DriverNode>> getTokenRangeToReplicas(
            final TableReference tableReference,
            final Node currentNode)
    {
        String keyspace = tableReference.getKeyspace();
        return maybeRenew(keyspace, currentNode);
    }

    private Map<LongTokenRange, Set<DriverNode>> maybeRenew(
            final String keyspace,
            final Node currentNode)
    {
        TokenMap tokenMap = mySession.getMetadata().getTokenMap()
                .orElseThrow(() -> new IllegalStateException("Cannot determine ranges, is metadata/tokenMap disabled?"));
        String cacheKey = keyspace + ":" + currentNode.getHostId() + ":" + System.identityHashCode(tokenMap);
        return KEYSPACE_REPLICATION_CACHE.get(cacheKey, k -> buildTokenMap(keyspace, false, currentNode, tokenMap));
    }

    /**
     * Get token ranges.
     *
     * @param tableReference Table reference.
     * @param currentNode The node to calculate the replication for.
     * @return Nodes and their ranges
     */
    @Override
    public Map<LongTokenRange, Set<DriverNode>> getTokenRanges(
            final TableReference tableReference,
            final Node currentNode)
    {
        String keyspace = tableReference.getKeyspace();
        return maybeRenewClusterWide(keyspace, currentNode);
    }

    private Map<LongTokenRange, Set<DriverNode>> maybeRenewClusterWide(
            final String keyspace,
            final Node currentNode)
    {
        TokenMap tokenMap = mySession.getMetadata().getTokenMap()
                .orElseThrow(() -> new IllegalStateException("Cannot determine ranges, is metadata/tokenMap disabled?"));
        String cacheKey = keyspace + ":" + currentNode.getHostId() + ":" + System.identityHashCode(tokenMap);
        return CLUSTER_WIDE_KEYSPACE_REPLICATION_CACHE.get(cacheKey, k -> buildTokenMap(keyspace, true, currentNode, tokenMap));
    }

    private Map<LongTokenRange, Set<DriverNode>> buildTokenMap(
            final String keyspace,
            final boolean clusterWide,
            final Node currentNode,
            final TokenMap tokenMap)
    {
        Map<LongTokenRange, Set<DriverNode>> replication = new LinkedHashMap<>();
        Map<Set<Node>, Set<DriverNode>> replicaCache = new HashMap<>();
        String keyspaceName = quoteIfNeeded(keyspace);
        Set<TokenRange> tokenRanges;
        if (clusterWide)
        {
            tokenRanges = tokenMap.getTokenRanges();
        }
        else
        {
            tokenRanges = tokenMap.getTokenRanges(keyspaceName, currentNode);
        }
        for (TokenRange tokenRange : tokenRanges)
        {
            LongTokenRange longTokenRange = convert(tokenRange);
            Set<DriverNode> replicas
                    = replicaCache.computeIfAbsent(tokenMap.getReplicas(keyspaceName, tokenRange), this::convert);

            replication.put(longTokenRange, replicas);
        }

        return OrderedCollections.mapCopyOf(replication);
    }

    private Set<DriverNode> convert(final Set<Node> nodes)
    {
        Set<DriverNode> resolved = new LinkedHashSet<>();
        for (Node node : nodes)
        {
            Optional<InetSocketAddress> broadcastAddress = node.getBroadcastAddress();
            if (broadcastAddress.isPresent())
            {
                Optional<DriverNode> resolvedNode = myNodeResolver.fromIp(broadcastAddress.get().getAddress());
                if (resolvedNode.isPresent())
                {
                    resolved.add(resolvedNode.get());
                }
                else
                {
                    LOG.warn("Node {} - {} not found in node resolver", node.getHostId(), broadcastAddress.get());
                }
            }
            else
            {
                LOG.warn("Could not determine broadcast address for node {}", node.getHostId());
            }
        }
        return OrderedCollections.setCopyOf(resolved);
    }

    private LongTokenRange convert(final TokenRange range)
    {
        // Assuming murmur3 partitioner
        long start = ((Murmur3Token) range.getStart()).getValue();
        long end = ((Murmur3Token) range.getEnd()).getValue();
        return LongTokenRange.of(start, end);
    }
}
