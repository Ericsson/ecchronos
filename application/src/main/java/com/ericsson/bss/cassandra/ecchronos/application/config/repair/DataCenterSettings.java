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
package com.ericsson.bss.cassandra.ecchronos.application.config.repair;

import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import java.util.List;
import java.util.Locale;

/**
 * The rules for the datacenter settings of a repair configuration, {@code datacenters} and
 * {@code random_datacenters}, which restrict the datacenters a repair of type all_replicated_ranges involves.
 */
final class DataCenterSettings
{
    private DataCenterSettings()
    {
    }

    /**
     * Validates the datacenter settings of a repair configuration.
     *
     * @param repairConfigType the repair config type, which the messages start with, for example {@code Global}.
     * @param repairType the repair type of the repair configuration.
     * @param dataCenters the configured datacenter names, empty if none are.
     * @param randomDataCenters the configured number of random datacenters, or null if it is not configured.
     * @throws IllegalArgumentException if the settings cannot be used.
     */
    static void validate(
            final String repairConfigType,
            final RepairType repairType,
            final List<String> dataCenters,
            final Integer randomDataCenters)
    {
        boolean hasList = !dataCenters.isEmpty();
        boolean hasRandom = randomDataCenters != null;

        requireNamed(repairConfigType, dataCenters);
        requireAtMostOne(repairConfigType, hasList, hasRandom);
        requireNotNegative(repairConfigType, randomDataCenters);
        requireAllReplicatedRanges(repairConfigType, repairType, hasList || hasRandom);
    }

    private static void requireNamed(final String repairConfigType, final List<String> dataCenters)
    {
        for (String dataCenter : dataCenters)
        {
            if (dataCenter == null || dataCenter.isBlank())
            {
                throw new IllegalArgumentException(String.format(
                        "%s datacenters cannot contain a blank datacenter name: %s", repairConfigType, dataCenters));
            }
        }
    }

    private static void requireAtMostOne(final String repairConfigType, final boolean hasList, final boolean hasRandom)
    {
        if (hasList && hasRandom)
        {
            throw new IllegalArgumentException(String.format(
                    "%s datacenters and random_datacenters cannot both be set, use one of them", repairConfigType));
        }
    }

    private static void requireNotNegative(final String repairConfigType, final Integer randomDataCenters)
    {
        if (randomDataCenters != null && randomDataCenters < 0)
        {
            throw new IllegalArgumentException(String.format(
                    "%s random_datacenters cannot be negative: %d", repairConfigType, randomDataCenters));
        }
    }

    private static void requireAllReplicatedRanges(
            final String repairConfigType,
            final RepairType repairType,
            final boolean hasSettings)
    {
        if (hasSettings && repairType != RepairType.ALL_REPLICATED_RANGES)
        {
            throw new IllegalArgumentException(String.format(
                    "%s datacenters and random_datacenters only apply to repair_type all_replicated_ranges, not %s",
                    repairConfigType, repairType.name().toLowerCase(Locale.US)));
        }
    }
}
