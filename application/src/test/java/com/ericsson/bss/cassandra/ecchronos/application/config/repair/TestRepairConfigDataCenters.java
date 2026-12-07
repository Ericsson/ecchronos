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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import org.junit.Test;
import tools.jackson.databind.DatabindException;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * The datacenters a repair of type all_replicated_ranges involves: the {@code datacenters} list and the
 * {@code random_datacenters} number, in the global repair configuration and in a schedule of a table.
 */
public class TestRepairConfigDataCenters
{
    private static final String PER_TABLE = """
            keyspaces:
              - name: ks
                tables:
                  - name: listed
                    repair_type: all_replicated_ranges
                    datacenters:
                      - dc3
                      - dc2
                  - name: random
                    repair_type: all_replicated_ranges
                    random_datacenters: 2
                  - name: local_only
                    repair_type: all_replicated_ranges
                    random_datacenters: 0
                  - name: plain
                    repair_type: all_replicated_ranges
                  - name: vnode
                    repair_type: vnode
            """;

    private static GlobalRepairConfig global(final String yaml)
    {
        return new YAMLMapper().readValue(yaml, GlobalRepairConfig.class);
    }

    private static RepairConfiguration forTable(final String table)
    {
        RepairSchedule schedule = new YAMLMapper().readValue(PER_TABLE, RepairSchedule.class);
        return schedule.getRepairConfigurations("ks", table).iterator().next();
    }

    // --- global configuration ---------------------------------------------------------------

    @Test
    public void testDataCentersAreNotRestrictedByDefault()
    {
        GlobalRepairConfig config = global("repair_type: all_replicated_ranges");
        config.validate("Global");

        RepairConfiguration repairConfiguration = config.asRepairConfiguration();

        assertThat(config.getDataCenters()).isEmpty();
        assertThat(config.getRandomDataCenters()).isNull();
        assertThat(repairConfiguration.isDataCenterRestricted()).isFalse();
    }

    @Test
    public void testAListOfDataCenters()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters:
                  - dc3
                  - dc2
                """);
        config.validate("Global");

        RepairConfiguration repairConfiguration = config.asRepairConfiguration();

        assertThat(repairConfiguration.getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
        assertThat(repairConfiguration.getDataCenters()).containsExactly("dc2", "dc3");
        assertThat(repairConfiguration.getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testAListOfDataCentersInTheFlowStyle()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters: [dc1, dc2]
                """);

        assertThat(config.asRepairConfiguration().getDataCenters()).containsExactly("dc1", "dc2");
    }

    @Test
    public void testANumberOfRandomDataCenters()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                random_datacenters: 2
                """);
        config.validate("Global");

        RepairConfiguration repairConfiguration = config.asRepairConfiguration();

        assertThat(repairConfiguration.getRandomDataCenters()).hasValue(2);
        assertThat(repairConfiguration.getDataCenters()).isEmpty();
    }

    @Test
    public void testZeroRandomDataCentersIsAllowedAndIsNotTheSameAsNoRestriction()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                random_datacenters: 0
                """);
        config.validate("Global");

        assertThat(config.asRepairConfiguration().getRandomDataCenters()).hasValue(0);
        assertThat(config.asRepairConfiguration().isDataCenterRestricted()).isTrue();
    }

    @Test
    public void testAnEmptyListOfDataCentersIsNoRestriction()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters: []
                """);
        config.validate("Global");

        assertThat(config.asRepairConfiguration().isDataCenterRestricted()).isFalse();
    }

    @Test
    public void testTheRepairTypeCanBeInUpperCaseToo()
    {
        GlobalRepairConfig config = global("""
                repair_type: ALL_REPLICATED_RANGES
                random_datacenters: 1
                """);

        config.validate("Global");

        assertThat(config.asRepairConfiguration().getRandomDataCenters()).hasValue(1);
    }

    @Test
    public void testAListAndANumberCannotBeCombined()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters: [dc2]
                random_datacenters: 1
                """);

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> config.validate("Global"))
                .withMessageContaining("Global")
                .withMessageContaining("datacenters and random_datacenters cannot both be set");
    }

    @Test
    public void testAZeroAndAListCannotBeCombinedEither()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters: [dc2]
                random_datacenters: 0
                """);

        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> config.validate("Global"));
    }

    @Test
    public void testANegativeNumberOfRandomDataCentersIsRefused()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                random_datacenters: -1
                """);

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> config.validate("Global"))
                .withMessageContaining("random_datacenters cannot be negative");
    }

    @Test
    public void testABlankDataCenterNameIsRefused()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters: [dc2, " "]
                """);

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> config.validate("Global"))
                .withMessageContaining("blank");
    }

    @Test
    public void testAMissingDataCenterNameIsRefused()
    {
        GlobalRepairConfig config = global("""
                repair_type: all_replicated_ranges
                datacenters:
                  - dc2
                  -
                """);

        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> config.validate("Global"));
    }

    @Test
    public void testDataCentersOnlyApplyToAllReplicatedRanges()
    {
        for (String type : new String[] {"vnode", "parallel_vnode", "incremental", "primary_range"})
        {
            GlobalRepairConfig listed = global("repair_type: " + type + "\ndatacenters: [dc2]\n");
            GlobalRepairConfig random = global("repair_type: " + type + "\nrandom_datacenters: 1\n");

            assertThatExceptionOfType(IllegalArgumentException.class)
                    .as("datacenters with %s", type)
                    .isThrownBy(() -> listed.validate("Global"))
                    .withMessageContaining("only apply to repair_type all_replicated_ranges")
                    .withMessageContaining(type);
            assertThatExceptionOfType(IllegalArgumentException.class)
                    .as("random_datacenters with %s", type)
                    .isThrownBy(() -> random.validate("Global"));
        }
    }

    @Test
    public void testTheDefaultRepairTypeCannotHaveDataCenters()
    {
        // vnode is the default repair type.
        GlobalRepairConfig config = global("datacenters: [dc2]\n");

        assertThatExceptionOfType(IllegalArgumentException.class).isThrownBy(() -> config.validate("Global"));
    }

    @Test
    public void testOtherRepairTypesNeedNoDataCenters()
    {
        for (String type : new String[] {"vnode", "parallel_vnode", "incremental", "primary_range"})
        {
            GlobalRepairConfig config = global("repair_type: " + type + "\n");

            config.validate("Global");

            assertThat(config.asRepairConfiguration().isDataCenterRestricted()).isFalse();
        }
    }

    // --- the schedule of a table -------------------------------------------------------------

    @Test
    public void testATableCanHaveAListOfDataCenters()
    {
        RepairConfiguration listed = forTable("listed");

        assertThat(listed.getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
        assertThat(listed.getDataCenters()).containsExactly("dc2", "dc3");
        assertThat(listed.getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testATableCanHaveANumberOfRandomDataCenters()
    {
        assertThat(forTable("random").getRandomDataCenters()).hasValue(2);
        assertThat(forTable("random").getDataCenters()).isEmpty();
    }

    @Test
    public void testATableCanHaveTheLocalDataCenterOnly()
    {
        assertThat(forTable("local_only").getRandomDataCenters()).hasValue(0);
    }

    @Test
    public void testATableDoesNotInheritDataCentersFromAnotherTable()
    {
        RepairConfiguration plain = forTable("plain");

        assertThat(plain.isDataCenterRestricted()).isFalse();
        assertThat(forTable("vnode").isDataCenterRestricted()).isFalse();
    }

    @Test
    public void testTheSchedulesOfATableAreKeptApartWhenTheyDifferInDataCenters()
    {
        String yaml = """
                keyspaces:
                  - name: ks
                    tables:
                      - name: t
                        repair_type: all_replicated_ranges
                        datacenters: [dc2]
                      - name: t
                        repair_type: all_replicated_ranges
                        datacenters: [dc3]
                """;

        RepairSchedule schedule = new YAMLMapper().readValue(yaml, RepairSchedule.class);

        assertThat(schedule.getRepairConfigurations("ks", "t")).hasSize(2);
    }

    @Test
    public void testATableWithAListAndANumberIsRefused()
    {
        String yaml = """
                keyspaces:
                  - name: ks
                    tables:
                      - name: t
                        repair_type: all_replicated_ranges
                        datacenters: [dc2]
                        random_datacenters: 1
                """;

        assertThatExceptionOfType(DatabindException.class)
                .isThrownBy(() -> new YAMLMapper().readValue(yaml, RepairSchedule.class))
                .havingRootCause()
                .withMessageContaining("cannot both be set");
    }

    @Test
    public void testATableOfAnotherRepairTypeWithDataCentersIsRefused()
    {
        String yaml = """
                keyspaces:
                  - name: ks
                    tables:
                      - name: t
                        repair_type: incremental
                        datacenters: [dc2]
                """;

        assertThatExceptionOfType(DatabindException.class)
                .isThrownBy(() -> new YAMLMapper().readValue(yaml, RepairSchedule.class))
                .havingRootCause()
                .withMessageContaining("only apply to repair_type all_replicated_ranges");
    }
}
