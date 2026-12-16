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
package com.ericsson.bss.cassandra.ecchronos.core.state;

import com.ericsson.bss.cassandra.ecchronos.utils.collections.OrderedCollections;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.DriverNode;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

public class TestVnodeRepairState
{
    @Test
    public void testVnodeRepairState()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);
        DriverNode node2 = mock(DriverNode.class);
        DriverNode node3 = mock(DriverNode.class);

        VnodeRepairState vnodeRepairState = new VnodeRepairState(range, OrderedCollections.setOf(node1, node2, node3), VnodeRepairState.UNREPAIRED);

        assertThat(vnodeRepairState.getReplicas()).containsExactlyInAnyOrder(node1, node2, node3);
        assertThat(vnodeRepairState.getTokenRange()).isEqualTo(range);
        assertThat(vnodeRepairState.lastRepairedAt()).isEqualTo(VnodeRepairState.UNREPAIRED);
        assertThat(vnodeRepairState.isSameVnode(vnodeRepairState)).isTrue();
    }

    @Test
    public void testVnodeRepairStateRepairedAtIsSet()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);
        DriverNode node2 = mock(DriverNode.class);
        DriverNode node3 = mock(DriverNode.class);
        long repairedAt = 1234L;

        VnodeRepairState vnodeRepairState = new VnodeRepairState(range, OrderedCollections.setOf(node1, node2, node3), repairedAt);

        assertThat(vnodeRepairState.lastRepairedAt()).isEqualTo(repairedAt);
    }

    @Test
    public void testVnodeWithDifferentReplicasIsNotSame()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);
        DriverNode node2 = mock(DriverNode.class);
        DriverNode node3 = mock(DriverNode.class);

        VnodeRepairState vnodeRepairState = new VnodeRepairState(range, OrderedCollections.setOf(node1, node2), VnodeRepairState.UNREPAIRED);
        VnodeRepairState otherVnodeRepairState = new VnodeRepairState(range, OrderedCollections.setOf(node1, node3), VnodeRepairState.UNREPAIRED);

        assertThat(vnodeRepairState.isSameVnode(otherVnodeRepairState)).isFalse();
    }

    @Test
    public void testDifferentVnodesAreNotSame()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        LongTokenRange otherRange = new LongTokenRange(2, 3);
        DriverNode node1 = mock(DriverNode.class);
        DriverNode node2 = mock(DriverNode.class);
        DriverNode node3 = mock(DriverNode.class);

        VnodeRepairState vnodeRepairState = new VnodeRepairState(range, OrderedCollections.setOf(node1, node2, node3), VnodeRepairState.UNREPAIRED);
        VnodeRepairState otherVnodeRepairState = new VnodeRepairState(otherRange, OrderedCollections.setOf(node1, node2, node3), VnodeRepairState.UNREPAIRED);

        assertThat(vnodeRepairState.isSameVnode(otherVnodeRepairState)).isFalse();
    }

    @Test
    public void testEqualsContract()
    {
        EqualsVerifier.forClass(VnodeRepairState.class)
                .usingGetClass()
                .verify();
    }

    @Test
    public void testGetRepairTimeComputed()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);

        VnodeRepairState state = new VnodeRepairState(range, OrderedCollections.setOf(node1), 1000L, 1500L);

        assertThat(state.getRepairTime()).isEqualTo(500L);
    }

    @Test
    public void testGetRepairTimeWhenUnrepaired()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);

        VnodeRepairState state = new VnodeRepairState(range, OrderedCollections.setOf(node1), 1000L);

        assertThat(state.getRepairTime()).isEqualTo(0L);
    }

    @Test
    public void testGetRepairTimeWithExplicitUnrepairedFinished()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);

        VnodeRepairState state = new VnodeRepairState(range, OrderedCollections.setOf(node1), 1000L, VnodeRepairState.UNREPAIRED);

        assertThat(state.getRepairTime()).isEqualTo(0L);
    }

    @Test
    public void testDeprecatedConstructorProducesSameResult()
    {
        LongTokenRange range = new LongTokenRange(1, 2);
        DriverNode node1 = mock(DriverNode.class);

        VnodeRepairState state = new VnodeRepairState(range, OrderedCollections.setOf(node1), 1000L, 1500L, 500L);

        assertThat(state.getRepairTime()).isEqualTo(500L);
        assertThat(state.getStartedAt()).isEqualTo(1000L);
        assertThat(state.getFinishedAt()).isEqualTo(1500L);
    }
}
