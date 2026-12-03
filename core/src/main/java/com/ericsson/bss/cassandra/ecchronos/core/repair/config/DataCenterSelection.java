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
package com.ericsson.bss.cassandra.ecchronos.core.repair.config;

import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;

/**
 * The datacenters a repair of type
 * {@link com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType#ALL_REPLICATED_RANGES} is asked to
 * involve, either a list of datacenters or a number of datacenters that is selected at random. It is what a request for
 * a repair can give, to override the datacenters of the repair configuration, see
 * {@link RepairConfiguration.Builder#withDataCenterOverride(DataCenterSelection)}.
 * <p>
 * It is empty when the request does not ask for any, which leaves the repair configuration as it is.
 */
public final class DataCenterSelection
{
    private static final DataCenterSelection NONE = new DataCenterSelection(Collections.emptySet(), OptionalInt.empty());

    private final Set<String> myDataCenters;
    private final OptionalInt myRandomDataCenters;

    private DataCenterSelection(final Set<String> dataCenters, final OptionalInt randomDataCenters)
    {
        myDataCenters = dataCenters;
        myRandomDataCenters = randomDataCenters;
    }

    /**
     * No datacenters asked for.
     *
     * @return the empty selection.
     */
    public static DataCenterSelection none()
    {
        return NONE;
    }

    /**
     * Datacenters asked for, either by name or as a number to select at random, or none.
     *
     * @param dataCenters the datacenter names, or null or empty for none.
     * @param randomDataCenters the number of datacenters to select at random, or null for none. 0 is the local
     *        datacenter only.
     * @return the selection, which is empty if neither is given.
     * @throws IllegalArgumentException if both are given, if a name is blank, or if the number is negative.
     */
    public static DataCenterSelection of(final Collection<String> dataCenters, final Integer randomDataCenters)
    {
        boolean hasNames = dataCenters != null && !dataCenters.isEmpty();
        if (hasNames && randomDataCenters != null)
        {
            throw new IllegalArgumentException("Datacenters and a number of random datacenters cannot both be given");
        }
        if (randomDataCenters != null)
        {
            return ofRandom(randomDataCenters);
        }
        if (!hasNames)
        {
            return NONE;
        }
        return ofNames(dataCenters);
    }

    private static DataCenterSelection ofRandom(final int randomDataCenters)
    {
        if (randomDataCenters < 0)
        {
            throw new IllegalArgumentException("The number of random datacenters cannot be negative: "
                    + randomDataCenters);
        }
        return new DataCenterSelection(Collections.emptySet(), OptionalInt.of(randomDataCenters));
    }

    private static DataCenterSelection ofNames(final Collection<String> dataCenters)
    {
        for (String name : dataCenters)
        {
            if (name == null || name.isBlank())
            {
                throw new IllegalArgumentException("A datacenter name cannot be blank: " + dataCenters);
            }
        }
        return new DataCenterSelection(Collections.unmodifiableSet(new TreeSet<>(dataCenters)), OptionalInt.empty());
    }

    /**
     * Gets the datacenters that are asked for by name.
     *
     * @return the datacenter names, in order, or an empty set.
     */
    public Set<String> getDataCenters()
    {
        return myDataCenters;
    }

    /**
     * Gets the number of datacenters to select at random that is asked for.
     *
     * @return the number, or empty if it is not asked for.
     */
    public OptionalInt getRandomDataCenters()
    {
        return myRandomDataCenters;
    }

    /**
     * Whether nothing is asked for.
     *
     * @return true if neither datacenters nor a number of random datacenters is given.
     */
    public boolean isEmpty()
    {
        return myDataCenters.isEmpty() && myRandomDataCenters.isEmpty();
    }

    @Override
    public boolean equals(final Object o)
    {
        if (this == o)
        {
            return true;
        }
        if (o == null || getClass() != o.getClass())
        {
            return false;
        }
        DataCenterSelection that = (DataCenterSelection) o;
        return Objects.equals(myDataCenters, that.myDataCenters)
                && Objects.equals(myRandomDataCenters, that.myRandomDataCenters);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(myDataCenters, myRandomDataCenters);
    }

    @Override
    public String toString()
    {
        return String.format("DataCenterSelection(dataCenters=%s,randomDataCenters=%s)", myDataCenters,
                myRandomDataCenters);
    }
}
