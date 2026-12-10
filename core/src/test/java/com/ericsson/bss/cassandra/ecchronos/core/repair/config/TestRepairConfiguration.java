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

import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairParallelism;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class TestRepairConfiguration
{
    private static final long DEFAULT_REPAIR_INTERVAL_IN_MS = TimeUnit.DAYS.toMillis(7);
    private static final long DEFAULT_REPAIR_WARNING_TIME_IN_MS = TimeUnit.DAYS.toMillis(8);
    private static final long DEFAULT_REPAIR_ERROR_TIME_IN_MS = TimeUnit.DAYS.toMillis(10);
    private static final RepairParallelism DEFAULT_REPAIR_PARALLELISM = RepairParallelism.PARALLEL;
    private static final double DEFAULT_REPAIR_UNWIND_RATIO = 0.0d;
    private static final long DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES = Long.MAX_VALUE;
    private static final long DEFAULT_BACKOFF_IN_MS = TimeUnit.MINUTES.toMillis(30);
    private static final RepairType DEFAULT_REPAIR_TYPE = RepairType.VNODE;

    @Test
    public void testDefaultValues()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder().build();

        assertThat(RepairConfiguration.DEFAULT).isEqualTo(repairConfiguration);

        assertThat(repairConfiguration.getRepairParallelism()).isEqualTo(DEFAULT_REPAIR_PARALLELISM);
        assertThat(repairConfiguration.getRepairIntervalInMs()).isEqualTo(DEFAULT_REPAIR_INTERVAL_IN_MS);
        assertThat(repairConfiguration.getRepairWarningTimeInMs()).isEqualTo(DEFAULT_REPAIR_WARNING_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairErrorTimeInMs()).isEqualTo(DEFAULT_REPAIR_ERROR_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairUnwindRatio()).isEqualTo(DEFAULT_REPAIR_UNWIND_RATIO);
        assertThat(repairConfiguration.getTargetRepairSizeInBytes()).isEqualTo(DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES);
        assertThat(repairConfiguration.getBackoffInMs()).isEqualTo(DEFAULT_BACKOFF_IN_MS);
        assertThat(repairConfiguration.getRepairType()).isEqualTo(DEFAULT_REPAIR_TYPE);
    }

    @Test
    public void testDefaultHistoryLookbackIntervalsIsTwo()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder().build();
        assertThat(repairConfiguration.getHistoryLookbackIntervals()).isEqualTo(2);
    }

    @Test
    public void testColdStartLookbackIsIntervalsTimesRepairInterval()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withRepairInterval(7, TimeUnit.DAYS)
                .withHistoryLookbackIntervals(2)
                .build();
        assertThat(repairConfiguration.getColdStartLookbackInMs())
                .isEqualTo(2L * TimeUnit.DAYS.toMillis(7));

        RepairConfiguration custom = RepairConfiguration.newBuilder()
                .withRepairInterval(1, TimeUnit.HOURS)
                .withHistoryLookbackIntervals(5)
                .build();
        assertThat(custom.getColdStartLookbackInMs()).isEqualTo(5L * TimeUnit.HOURS.toMillis(1));
    }

    @Test
    public void testColdStartLookbackZeroWhenIntervalsZero()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withRepairInterval(7, TimeUnit.DAYS)
                .withHistoryLookbackIntervals(0)
                .build();
        assertThat(repairConfiguration.getHistoryLookbackIntervals()).isZero();
        assertThat(repairConfiguration.getColdStartLookbackInMs()).isZero();
    }

    @Test
    public void testNegativeHistoryLookbackIntervalsClampedToZero()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withHistoryLookbackIntervals(-3)
                .build();
        assertThat(repairConfiguration.getHistoryLookbackIntervals()).isZero();
    }

    @Test
    public void testSetInterval()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withRepairInterval(1, TimeUnit.SECONDS)
                .build();

        assertThat(repairConfiguration.getRepairParallelism()).isEqualTo(DEFAULT_REPAIR_PARALLELISM);
        assertThat(repairConfiguration.getRepairIntervalInMs()).isEqualTo(1000L);
        assertThat(repairConfiguration.getRepairWarningTimeInMs()).isEqualTo(DEFAULT_REPAIR_WARNING_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairErrorTimeInMs()).isEqualTo(DEFAULT_REPAIR_ERROR_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairUnwindRatio()).isEqualTo(DEFAULT_REPAIR_UNWIND_RATIO);
        assertThat(repairConfiguration.getTargetRepairSizeInBytes()).isEqualTo(DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES);
        assertThat(repairConfiguration.getBackoffInMs()).isEqualTo(DEFAULT_BACKOFF_IN_MS);
        assertThat(repairConfiguration.getRepairType()).isEqualTo(DEFAULT_REPAIR_TYPE);
    }

    @Test
    public void testSetRepairUnwindRatio()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withRepairUnwindRatio(1.0d)
                .build();

        assertThat(repairConfiguration.getRepairParallelism()).isEqualTo(DEFAULT_REPAIR_PARALLELISM);
        assertThat(repairConfiguration.getRepairIntervalInMs()).isEqualTo(DEFAULT_REPAIR_INTERVAL_IN_MS);
        assertThat(repairConfiguration.getRepairWarningTimeInMs()).isEqualTo(DEFAULT_REPAIR_WARNING_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairErrorTimeInMs()).isEqualTo(DEFAULT_REPAIR_ERROR_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairUnwindRatio()).isEqualTo(1.0d);
        assertThat(repairConfiguration.getTargetRepairSizeInBytes()).isEqualTo(DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES);
        assertThat(repairConfiguration.getBackoffInMs()).isEqualTo(DEFAULT_BACKOFF_IN_MS);
        assertThat(repairConfiguration.getRepairType()).isEqualTo(DEFAULT_REPAIR_TYPE);
    }

    @Test
    public void testSetTargetRepairSizeInBytes()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withTargetRepairSizeInBytes(1024L)
                .build();

        assertThat(repairConfiguration.getRepairParallelism()).isEqualTo(DEFAULT_REPAIR_PARALLELISM);
        assertThat(repairConfiguration.getRepairIntervalInMs()).isEqualTo(DEFAULT_REPAIR_INTERVAL_IN_MS);
        assertThat(repairConfiguration.getRepairWarningTimeInMs()).isEqualTo(DEFAULT_REPAIR_WARNING_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairErrorTimeInMs()).isEqualTo(DEFAULT_REPAIR_ERROR_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairUnwindRatio()).isEqualTo(DEFAULT_REPAIR_UNWIND_RATIO);
        assertThat(repairConfiguration.getTargetRepairSizeInBytes()).isEqualTo(1024L);
        assertThat(repairConfiguration.getBackoffInMs()).isEqualTo(DEFAULT_BACKOFF_IN_MS);
        assertThat(repairConfiguration.getRepairType()).isEqualTo(DEFAULT_REPAIR_TYPE);
    }

    @Test
    public void testSetBackoff()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withBackoff(1, TimeUnit.SECONDS)
                .build();

        assertThat(repairConfiguration.getRepairParallelism()).isEqualTo(DEFAULT_REPAIR_PARALLELISM);
        assertThat(repairConfiguration.getRepairIntervalInMs()).isEqualTo(DEFAULT_REPAIR_INTERVAL_IN_MS);
        assertThat(repairConfiguration.getRepairWarningTimeInMs()).isEqualTo(DEFAULT_REPAIR_WARNING_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairErrorTimeInMs()).isEqualTo(DEFAULT_REPAIR_ERROR_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairUnwindRatio()).isEqualTo(DEFAULT_REPAIR_UNWIND_RATIO);
        assertThat(repairConfiguration.getTargetRepairSizeInBytes()).isEqualTo(DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES);
        assertThat(repairConfiguration.getBackoffInMs()).isEqualTo(1000L);
        assertThat(repairConfiguration.getRepairType()).isEqualTo(DEFAULT_REPAIR_TYPE);
    }

    @Test
    public void testSetRepairType()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withRepairType(RepairType.INCREMENTAL)
                .build();

        assertThat(repairConfiguration.getRepairParallelism()).isEqualTo(DEFAULT_REPAIR_PARALLELISM);
        assertThat(repairConfiguration.getRepairIntervalInMs()).isEqualTo(DEFAULT_REPAIR_INTERVAL_IN_MS);
        assertThat(repairConfiguration.getRepairWarningTimeInMs()).isEqualTo(DEFAULT_REPAIR_WARNING_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairErrorTimeInMs()).isEqualTo(DEFAULT_REPAIR_ERROR_TIME_IN_MS);
        assertThat(repairConfiguration.getRepairUnwindRatio()).isEqualTo(DEFAULT_REPAIR_UNWIND_RATIO);
        assertThat(repairConfiguration.getTargetRepairSizeInBytes()).isEqualTo(DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES);
        assertThat(repairConfiguration.getBackoffInMs()).isEqualTo(DEFAULT_BACKOFF_IN_MS);
        assertThat(repairConfiguration.getRepairType()).isEqualTo(RepairType.INCREMENTAL);
    }

    @Test
    public void testDataCentersAreNotRestrictedByDefault()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder().build();

        assertThat(repairConfiguration.getDataCenters()).isEmpty();
        assertThat(repairConfiguration.getRandomDataCenters()).isEmpty();
        assertThat(repairConfiguration.isDataCenterRestricted()).isFalse();
    }

    @Test
    public void testSetDataCenters()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withDataCenters(List.of("dc3", "dc1", "dc2", "dc1"))
                .build();

        // Without duplicates, and in order.
        assertThat(repairConfiguration.getDataCenters()).containsExactly("dc1", "dc2", "dc3");
        assertThat(repairConfiguration.getRandomDataCenters()).isEmpty();
        assertThat(repairConfiguration.isDataCenterRestricted()).isTrue();
    }

    @Test
    public void testSetRandomDataCenters()
    {
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder()
                .withRandomDataCenters(2)
                .build();

        assertThat(repairConfiguration.getRandomDataCenters()).hasValue(2);
        assertThat(repairConfiguration.getDataCenters()).isEmpty();
        assertThat(repairConfiguration.isDataCenterRestricted()).isTrue();
    }

    @Test
    public void testZeroRandomDataCentersIsARestriction()
    {
        // Only the datacenter of the node, which is not the same as not restricting the datacenters.
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder().withRandomDataCenters(0).build();

        assertThat(repairConfiguration.getRandomDataCenters()).hasValue(0);
        assertThat(repairConfiguration.isDataCenterRestricted()).isTrue();
        assertThat(repairConfiguration).isNotEqualTo(RepairConfiguration.DEFAULT);
    }

    @Test
    public void testNoDataCentersIsNotARestriction()
    {
        assertThat(RepairConfiguration.newBuilder().withDataCenters(null).build().isDataCenterRestricted()).isFalse();
        assertThat(RepairConfiguration.newBuilder().withDataCenters(List.of()).build().isDataCenterRestricted())
                .isFalse();
    }

    @Test
    public void testDataCentersAndRandomDataCentersCannotBeCombined()
    {
        RepairConfiguration.Builder builder = RepairConfiguration.newBuilder()
                .withDataCenters(List.of("dc2"))
                .withRandomDataCenters(1);

        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(builder::build);
    }

    @Test
    public void testNegativeRandomDataCentersAreRefused()
    {
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> RepairConfiguration.newBuilder().withRandomDataCenters(-1));
    }

    @Test
    public void testBlankDataCenterNamesAreRefused()
    {
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> RepairConfiguration.newBuilder().withDataCenters(List.of("dc1", " ")));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> RepairConfiguration.newBuilder().withDataCenters(List.of("")));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> RepairConfiguration.newBuilder().withDataCenters(Arrays.asList("dc1", null)));
    }

    @Test
    public void testTheDataCentersCannotBeChangedAfterwards()
    {
        List<String> names = new ArrayList<>(List.of("dc1"));
        RepairConfiguration repairConfiguration = RepairConfiguration.newBuilder().withDataCenters(names).build();

        names.add("dc2");

        assertThat(repairConfiguration.getDataCenters()).containsExactly("dc1");
        assertThatExceptionOfType(UnsupportedOperationException.class)
                .isThrownBy(() -> repairConfiguration.getDataCenters().add("dc3"));
    }

    @Test
    public void testCopyingAConfigurationKeepsItsDataCenters()
    {
        // The configuration of an on demand repair is a copy of the global one, with the repair type of the request.
        RepairConfiguration listed = RepairConfiguration.newBuilder().withDataCenters(List.of("dc2")).build();
        RepairConfiguration random = RepairConfiguration.newBuilder().withRandomDataCenters(3).build();

        RepairConfiguration listedCopy = RepairConfiguration.newBuilder(listed)
                .withRepairType(RepairType.ALL_REPLICATED_RANGES).build();
        RepairConfiguration randomCopy = RepairConfiguration.newBuilder(random)
                .withRepairType(RepairType.ALL_REPLICATED_RANGES).build();

        assertThat(listedCopy.getDataCenters()).containsExactly("dc2");
        assertThat(listedCopy.getRandomDataCenters()).isEmpty();
        assertThat(randomCopy.getRandomDataCenters()).hasValue(3);
        assertThat(randomCopy.getDataCenters()).isEmpty();
        assertThat(RepairConfiguration.newBuilder(listed).build()).isEqualTo(listed);
        assertThat(RepairConfiguration.newBuilder(random).build()).isEqualTo(random);
    }

    @Test
    public void testConfigurationsThatDifferInDataCentersAreDifferent()
    {
        // A table can have more than one configuration, kept in a set, so they must not be taken for one.
        RepairConfiguration noDataCenters = RepairConfiguration.newBuilder().build();
        RepairConfiguration dc1 = RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build();
        RepairConfiguration dc2 = RepairConfiguration.newBuilder().withDataCenters(List.of("dc2")).build();
        RepairConfiguration random1 = RepairConfiguration.newBuilder().withRandomDataCenters(1).build();
        RepairConfiguration random2 = RepairConfiguration.newBuilder().withRandomDataCenters(2).build();

        assertThat(new HashSet<>(List.of(noDataCenters, dc1, dc2, random1, random2))).hasSize(5);
        assertThat(dc1).isEqualTo(RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build());
        assertThat(dc1.hashCode()).isEqualTo(
                RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build().hashCode());
    }

    @Test
    public void testToStringShowsTheDataCenters()
    {
        assertThat(RepairConfiguration.newBuilder().withDataCenters(List.of("dc2", "dc1")).build().toString())
                .contains("dataCenters=[dc1, dc2]");
        assertThat(RepairConfiguration.newBuilder().withRandomDataCenters(2).build().toString())
                .contains("randomDataCenters=OptionalInt[2]");
    }

    @Test
    public void testEqualsContract()
    {
        EqualsVerifier.forClass(RepairConfiguration.class).usingGetClass().verify();
    }

    @Test
    public void testDataCenterOverrideReplacesDataCenters()
    {
        RepairConfiguration base = RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build();

        RepairConfiguration overridden = RepairConfiguration.newBuilder(base)
                .withDataCenterOverride(DataCenterSelection.of(List.of("dc2", "dc3"), null))
                .build();

        assertThat(overridden.getDataCenters()).containsExactly("dc2", "dc3");
        assertThat(overridden.getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testDataCenterOverrideReplacesRandomDataCentersWithDataCenters()
    {
        RepairConfiguration base = RepairConfiguration.newBuilder().withRandomDataCenters(3).build();

        RepairConfiguration overridden = RepairConfiguration.newBuilder(base)
                .withDataCenterOverride(DataCenterSelection.of(List.of("dc2"), null))
                .build();

        assertThat(overridden.getDataCenters()).containsExactly("dc2");
        assertThat(overridden.getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testDataCenterOverrideReplacesDataCentersWithRandomDataCenters()
    {
        RepairConfiguration base = RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build();

        RepairConfiguration overridden = RepairConfiguration.newBuilder(base)
                .withDataCenterOverride(DataCenterSelection.of(null, 0))
                .build();

        assertThat(overridden.getDataCenters()).isEmpty();
        assertThat(overridden.getRandomDataCenters()).hasValue(0);
    }

    @Test
    public void testEmptyDataCenterOverrideChangesNothing()
    {
        RepairConfiguration base = RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build();

        RepairConfiguration overridden = RepairConfiguration.newBuilder(base)
                .withDataCenterOverride(DataCenterSelection.none())
                .build();

        assertThat(overridden).isEqualTo(base);
    }

    @Test
    public void testDataCenterOverrideDoesNotChangeTheConfigItWasCopiedFrom()
    {
        RepairConfiguration base = RepairConfiguration.newBuilder().withDataCenters(List.of("dc1")).build();

        RepairConfiguration.newBuilder(base).withDataCenterOverride(DataCenterSelection.of(null, 1)).build();

        assertThat(base.getDataCenters()).containsExactly("dc1");
        assertThat(base.getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testCopyKeepsTargetRepairSizeAndIgnoreTwcsTables()
    {
        RepairConfiguration original = RepairConfiguration.newBuilder()
                .withTargetRepairSizeInBytes(1024L)
                .withIgnoreTWCSTables(true)
                .withRepairInterval(3, TimeUnit.DAYS)
                .build();

        RepairConfiguration copy = RepairConfiguration.newBuilder(original).build();

        assertThat(copy.getTargetRepairSizeInBytes()).isEqualTo(1024L);
        assertThat(copy.getIgnoreTWCSTables()).isTrue();
        assertThat(copy.getRepairIntervalInMs()).isEqualTo(TimeUnit.DAYS.toMillis(3));
    }

    @Test
    public void testCopyWithDataCentersEqualsOriginal()
    {
        RepairConfiguration original = nonDefaultBuilder().withDataCenters(List.of("dc1", "dc2")).build();

        assertThat(RepairConfiguration.newBuilder(original).build()).isEqualTo(original);
    }

    @Test
    public void testCopyWithRandomDataCentersEqualsOriginal()
    {
        RepairConfiguration original = nonDefaultBuilder().withRandomDataCenters(2).build();

        assertThat(RepairConfiguration.newBuilder(original).build()).isEqualTo(original);
    }

    /**
     * Guards the copy test above: every field of {@link RepairConfiguration} must be set to a non-default value by at
     * least one of the configurations used there. Otherwise a new field that is missing from the copy constructor
     * would go unnoticed, as the default value of the copy would equal the value of the original.
     */
    @Test
    public void testCopyTestsSetEveryFieldToNonDefaultValue() throws IllegalAccessException
    {
        RepairConfiguration withDataCenters = nonDefaultBuilder().withDataCenters(List.of("dc1")).build();
        RepairConfiguration withRandomDataCenters = nonDefaultBuilder().withRandomDataCenters(2).build();

        for (Field field : RepairConfiguration.class.getDeclaredFields())
        {
            // RepairParallelism has a single value, so there is no non-default value to set.
            if (Modifier.isStatic(field.getModifiers()) || field.getName().equals("myRepairParallelism"))
            {
                continue;
            }
            field.setAccessible(true);
            Object defaultValue = field.get(RepairConfiguration.DEFAULT);
            assertThat(field.get(withDataCenters).equals(defaultValue)
                    && field.get(withRandomDataCenters).equals(defaultValue))
                    .as("Field %s has its default value in the copy tests, set it in nonDefaultBuilder()",
                            field.getName())
                    .isFalse();
        }
    }

    private static RepairConfiguration.Builder nonDefaultBuilder()
    {
        return RepairConfiguration.newBuilder()
                .withParallelism(RepairParallelism.PARALLEL)
                .withRepairType(RepairType.INCREMENTAL)
                .withRepairInterval(3, TimeUnit.DAYS)
                .withInitialDelay(5, TimeUnit.HOURS)
                .withHistoryLookbackIntervals(7)
                .withRepairUnwindRatio(0.5d)
                .withTargetRepairSizeInBytes(1024L)
                .withRepairWarningTime(4, TimeUnit.DAYS)
                .withRepairErrorTime(5, TimeUnit.DAYS)
                .withIgnoreTWCSTables(true)
                .withBackoff(10, TimeUnit.MINUTES)
                .withPriorityGranularityUnit(TimeUnit.MINUTES);
    }
}
