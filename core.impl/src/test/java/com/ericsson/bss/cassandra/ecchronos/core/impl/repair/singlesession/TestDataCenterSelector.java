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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import org.junit.Test;

public class TestDataCenterSelector
{
    private static final String LOCAL = "dc1";
    private static final Set<String> REPLICATED_TO = Set.of("dc1", "dc2", "dc3", "dc4", "dc5");

    private final DataCenterSelector mySelector = new DataCenterSelector(new Random(42));

    private static RepairConfiguration listed(final String... dataCenters)
    {
        return RepairConfiguration.newBuilder()
                .withRepairType(RepairType.ALL_REPLICATED_RANGES)
                .withDataCenters(List.of(dataCenters))
                .build();
    }

    private static RepairConfiguration random(final int count)
    {
        return RepairConfiguration.newBuilder()
                .withRepairType(RepairType.ALL_REPLICATED_RANGES)
                .withRandomDataCenters(count)
                .build();
    }

    // --- not restricted ---------------------------------------------------------------

    @Test
    public void testWithoutDataCentersEveryDataCenterIsInvolved()
    {
        RepairConfiguration unrestricted = RepairConfiguration.newBuilder()
                .withRepairType(RepairType.ALL_REPLICATED_RANGES).build();

        assertThat(mySelector.select(LOCAL, REPLICATED_TO, unrestricted)).isEmpty();
    }

    // --- a list of datacenters ------------------------------------------------------------

    @Test
    public void testTheListedDataCentersAndTheLocalOneAreSelected()
    {
        assertThat(mySelector.select(LOCAL, REPLICATED_TO, listed("dc3", "dc2")))
                .contains(Set.of("dc1", "dc2", "dc3"));
    }

    @Test
    public void testTheLocalDataCenterIsSelectedWhenItIsNotListed()
    {
        assertThat(mySelector.select("dc4", REPLICATED_TO, listed("dc2"))).contains(Set.of("dc2", "dc4"));
    }

    @Test
    public void testListingTheLocalDataCenterDoesNotSelectItTwice()
    {
        assertThat(mySelector.select(LOCAL, REPLICATED_TO, listed("dc1", "dc2"))).contains(Set.of("dc1", "dc2"));
    }

    @Test
    public void testAListedDataCenterThatTheTableIsNotReplicatedToIsLeftOut()
    {
        assertThat(mySelector.select(LOCAL, Set.of("dc1", "dc2"), listed("dc2", "dc9"))).contains(Set.of("dc1", "dc2"));
    }

    @Test
    public void testNamesAreCaseSensitive()
    {
        // A name in the wrong case is another datacenter, which the table is not replicated to.
        assertThat(mySelector.select(LOCAL, REPLICATED_TO, listed("DC2"))).contains(Set.of("dc1"));
    }

    @Test
    public void testTheSelectionIsInOrder()
    {
        Optional<Set<String>> selected = mySelector.select("dc3", REPLICATED_TO, listed("dc5", "dc2", "dc4"));

        assertThat(selected.orElseThrow()).containsExactly("dc2", "dc3", "dc4", "dc5");
    }

    // --- a number of random datacenters ------------------------------------------------------

    @Test
    public void testTheLocalDataCenterIsAlwaysSelectedWithRandomDataCenters()
    {
        for (int count = 0; count <= REPLICATED_TO.size(); count++)
        {
            for (int draw = 0; draw < 50; draw++)
            {
                assertThat(mySelector.select(LOCAL, REPLICATED_TO, random(count)).orElseThrow()).contains(LOCAL);
            }
        }
    }

    @Test
    public void testTheNumberOfRandomDataCentersIsInAdditionToTheLocalOne()
    {
        for (int count = 0; count < REPLICATED_TO.size(); count++)
        {
            assertThat(mySelector.select(LOCAL, REPLICATED_TO, random(count)).orElseThrow()).hasSize(count + 1);
        }
    }

    @Test
    public void testZeroRandomDataCentersSelectsTheLocalDataCenterOnly()
    {
        assertThat(mySelector.select(LOCAL, REPLICATED_TO, random(0))).contains(Set.of(LOCAL));
    }

    @Test
    public void testTheRandomDataCentersAreAlwaysReplicatedToAndNeverTheLocalOneAgain()
    {
        for (int draw = 0; draw < 200; draw++)
        {
            Set<String> selected = mySelector.select("dc3", REPLICATED_TO, random(2)).orElseThrow();

            assertThat(selected).hasSize(3).contains("dc3").isSubsetOf(REPLICATED_TO);
        }
    }

    @Test
    public void testAllDataCentersAreSelectedWhenThereAreFewerThanTheNumber()
    {
        assertThat(mySelector.select(LOCAL, Set.of("dc1", "dc2", "dc3"), random(10))).contains(Set.of("dc1", "dc2", "dc3"));
    }

    @Test
    public void testWhenTheTableIsOnlyReplicatedToTheLocalDataCenterOnlyItIsSelected()
    {
        assertThat(mySelector.select(LOCAL, Set.of(LOCAL), random(3))).contains(Set.of(LOCAL));
    }

    @Test
    public void testTheLocalDataCenterIsSelectedEvenIfTheTableIsNotReplicatedToIt()
    {
        // The repair is started on a node of the local datacenter, whatever the replication says.
        assertThat(mySelector.select("dc9", REPLICATED_TO, random(1)).orElseThrow()).contains("dc9").hasSize(2);
    }

    @Test
    public void testEveryDataCenterIsSelectedAboutAsOftenAsTheOthers()
    {
        Map<String, Integer> selected = new HashMap<>();
        int draws = 4000;
        for (int draw = 0; draw < draws; draw++)
        {
            for (String dataCenter : mySelector.select(LOCAL, REPLICATED_TO, random(2)).orElseThrow())
            {
                selected.merge(dataCenter, 1, Integer::sum);
            }
        }

        // Two of the four others are selected each draw, so each is selected in half of them.
        assertThat(selected).containsEntry(LOCAL, draws);
        for (String dataCenter : List.of("dc2", "dc3", "dc4", "dc5"))
        {
            assertThat(selected.get(dataCenter)).isBetween(draws * 45 / 100, draws * 55 / 100);
        }
    }

    @Test
    public void testEverySelectionIsMadeAgain()
    {
        // A repair gets a selection of its own, so the selections of successive repairs differ.
        Set<Set<String>> selections = new TreeSet<>((first, second) -> first.toString().compareTo(second.toString()));
        for (int draw = 0; draw < 100; draw++)
        {
            selections.add(mySelector.select(LOCAL, REPLICATED_TO, random(2)).orElseThrow());
        }

        // There are 6 ways to select 2 of 4.
        assertThat(selections).hasSize(6);
    }

    @Test
    public void testTheSameSeedGivesTheSameSelections()
    {
        DataCenterSelector first = new DataCenterSelector(new Random(7));
        DataCenterSelector second = new DataCenterSelector(new Random(7));

        for (int draw = 0; draw < 20; draw++)
        {
            assertThat(first.select(LOCAL, REPLICATED_TO, random(2)))
                    .isEqualTo(second.select(LOCAL, REPLICATED_TO, random(2)));
        }
    }

    // --- misuse --------------------------------------------------------------------------

    @Test
    public void testTheLocalDataCenterMustBeKnownWhenTheDataCentersAreRestricted()
    {
        assertThatExceptionOfType(NullPointerException.class)
                .isThrownBy(() -> mySelector.select(null, REPLICATED_TO, random(1)));
    }

    // --- the datacenters that are not replicated to ----------------------------------------

    @Test
    public void testNotReplicatedToAreTheConfiguredDataCentersTheTableIsNotReplicatedTo()
    {
        assertThat(DataCenterSelector.notReplicatedTo(Set.of("dc2", "dc9", "dcX"), Set.of("dc1", "dc2")))
                .containsExactly("dc9", "dcX");
    }

    @Test
    public void testNotReplicatedToOfDataCentersThatAreAllReplicatedToIsEmpty()
    {
        assertThat(DataCenterSelector.notReplicatedTo(Set.of("dc2"), Set.of("dc1", "dc2"))).isEmpty();
        assertThat(DataCenterSelector.notReplicatedTo(Set.of(), Set.of("dc1"))).isEmpty();
    }
}
