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
package com.ericsson.bss.cassandra.ecchronos.core.impl.locks;

import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResource;
import com.ericsson.bss.cassandra.ecchronos.core.repair.RepairResourceFactory;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicaRepairGroup;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * Repair resource factory that creates a combination of repair resources based on other implementations.
 */
public class CombinedRepairResourceFactory implements RepairResourceFactory
{
    private final Set<RepairResourceFactory> myRepairResourceFactories;

    /**
     * Constructor.
     *
     * @param repairResourceFactories Repair resource factories
     */
    public CombinedRepairResourceFactory(final RepairResourceFactory... repairResourceFactories)
    {
        // The resources are collected into a hash set, so the order of the factories does not show.
        myRepairResourceFactories = Set.copyOf(Arrays.asList(repairResourceFactories));
    }

    /**
     * Get repair resources.
     *
     * @param replicaRepairGroup The replica repair group.
     * @return Repair resources
     */
    @Override
    public Set<RepairResource> getRepairResources(final ReplicaRepairGroup replicaRepairGroup)
    {
        Set<RepairResource> repairResources = new HashSet<>();

        for (RepairResourceFactory repairResourceFactory : myRepairResourceFactories)
        {
            repairResources.addAll(repairResourceFactory.getRepairResources(replicaRepairGroup));
        }

        return repairResources;
    }
}

