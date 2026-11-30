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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.singlesession;

import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

/**
 * Selects the datacenters a repair of type
 * {@link com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType#ALL_REPLICATED_RANGES} involves, when the
 * repair configuration restricts them.
 * <p>
 * The datacenter of the node that runs the repair, the local datacenter, is always involved. Besides it, a repair
 * involves either the configured datacenters, or a number of datacenters that are selected at random. The random
 * selection is made among the datacenters the table is replicated to, without the local datacenter, and is made every
 * time {@link #select} is called, so every repair gets a selection of its own.
 * <p>
 * Datacenters the table is not replicated to are never selected: they have nothing to repair, and the locks of a
 * repair are taken for the datacenters it involves.
 */
public final class DataCenterSelector
{
    private final Random myRandom;

    /**
     * Constructs a selector that selects with a random source of its own.
     */
    public DataCenterSelector()
    {
        this(new Random());
    }

    /**
     * Constructs a selector with the given source of randomness, which makes the selection reproducible.
     *
     * @param random the source of randomness. Must not be {@code null}.
     */
    public DataCenterSelector(final Random random)
    {
        myRandom = Preconditions.checkNotNull(random, "Random must be set");
    }

    /**
     * Selects the datacenters of a repair.
     *
     * @param localDataCenter the datacenter of the node that runs the repair. Must not be {@code null}.
     * @param replicaDataCenters the datacenters the table is replicated to, which are the ones to select from.
     * @param repairConfiguration the repair configuration, that tells which datacenters, or how many, to involve.
     * @return the datacenters to involve, in order and including the local datacenter, or empty if the repair
     *         configuration does not restrict the datacenters, which means that all of them are involved.
     */
    public Optional<Set<String>> select(
            final String localDataCenter,
            final Set<String> replicaDataCenters,
            final RepairConfiguration repairConfiguration)
    {
        if (!repairConfiguration.isDataCenterRestricted())
        {
            return Optional.empty();
        }
        Preconditions.checkNotNull(localDataCenter, "Local datacenter must be set");
        Set<String> selected = new TreeSet<>();
        selected.add(localDataCenter);

        OptionalInt random = repairConfiguration.getRandomDataCenters();
        if (random.isPresent())
        {
            List<String> candidates = new ArrayList<>(new TreeSet<>(replicaDataCenters));
            candidates.remove(localDataCenter);
            Collections.shuffle(candidates, myRandom);
            selected.addAll(candidates.subList(0, Math.min(random.getAsInt(), candidates.size())));
        }
        else
        {
            for (String dataCenter : repairConfiguration.getDataCenters())
            {
                if (replicaDataCenters.contains(dataCenter))
                {
                    selected.add(dataCenter);
                }
            }
        }
        return Optional.of(Collections.unmodifiableSet(selected));
    }

    /**
     * The configured datacenters that the table is not replicated to, which a repair therefore does not involve. A
     * name that is misspelled is one of them.
     *
     * @param configuredDataCenters the datacenters of the repair configuration.
     * @param replicaDataCenters the datacenters the table is replicated to.
     * @return the configured datacenters that are not replicated to, in order.
     */
    public static Set<String> notReplicatedTo(
            final Set<String> configuredDataCenters,
            final Set<String> replicaDataCenters)
    {
        Set<String> missing = new TreeSet<>(configuredDataCenters);
        missing.removeAll(replicaDataCenters);
        return Collections.unmodifiableSet(missing);
    }
}
