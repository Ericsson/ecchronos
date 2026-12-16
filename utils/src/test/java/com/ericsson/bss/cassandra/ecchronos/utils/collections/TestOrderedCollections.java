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
package com.ericsson.bss.cassandra.ecchronos.utils.collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.Test;

public class TestOrderedCollections
{
    @Test
    public void testSetOfKeepsTheOrderGiven()
    {
        // Many elements, as the order of a hash set of them would not be this one.
        List<String> names = new ArrayList<>();
        for (int i = 0; i < 50; i++)
        {
            names.add("dc" + (50 - i));
        }

        Set<String> set = OrderedCollections.setOf(names.toArray(new String[0]));

        assertThat(set).containsExactlyElementsOf(names);
    }

    @Test
    public void testSetOfDropsDuplicates()
    {
        assertThat(OrderedCollections.setOf("b", "a", "b", "c", "a")).containsExactly("b", "a", "c");
    }

    @Test
    public void testSetOfNothingIsEmpty()
    {
        assertThat(OrderedCollections.<String>setOf()).isEmpty();
    }

    @Test
    public void testSetCopyOfKeepsTheOrderOfTheCollection()
    {
        List<Integer> numbers = Arrays.asList(9, 3, 7, 1, 3, 5);

        assertThat(OrderedCollections.setCopyOf(numbers)).containsExactly(9, 3, 7, 1, 5);
    }

    @Test
    public void testSetCopyIsNotChangedByItsSource()
    {
        List<String> source = new ArrayList<>(List.of("a", "b"));

        Set<String> copy = OrderedCollections.setCopyOf(source);
        source.add("c");

        assertThat(copy).containsExactly("a", "b");
    }

    @Test
    public void testSetsAreUnmodifiable()
    {
        Set<String> set = OrderedCollections.setOf("a");

        assertThatThrownBy(() -> set.add("b")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> set.remove("a")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(set::clear).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> OrderedCollections.setCopyOf(List.of("a")).add("b"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testSetsAreEqualToOtherSetsWithTheSameElements()
    {
        Set<String> set = OrderedCollections.setOf("a", "b");

        assertThat(set).isEqualTo(Set.of("b", "a"));
        assertThat(set.hashCode()).isEqualTo(Set.of("a", "b").hashCode());
        assertThat(Set.of("a", "b")).isEqualTo(set);
    }

    @Test
    public void testSetsDoNotAcceptNull()
    {
        assertThatThrownBy(() -> OrderedCollections.setOf("a", null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> OrderedCollections.setCopyOf(Arrays.asList("a", null)))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    public void testMapCopyOfKeepsTheOrderOfTheMap()
    {
        Map<String, Integer> source = new LinkedHashMap<>();
        for (int i = 0; i < 50; i++)
        {
            source.put("key" + (50 - i), i);
        }

        Map<String, Integer> copy = OrderedCollections.mapCopyOf(source);

        assertThat(copy).isEqualTo(source);
        assertThat(copy.keySet()).containsExactlyElementsOf(source.keySet());
    }

    @Test
    public void testMapCopyIsUnmodifiableAndNotChangedByItsSource()
    {
        Map<String, Integer> source = new LinkedHashMap<>(Map.of("a", 1));

        Map<String, Integer> copy = OrderedCollections.mapCopyOf(source);
        source.put("b", 2);

        assertThat(copy).containsOnlyKeys("a");
        assertThatThrownBy(() -> copy.put("c", 3)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testMapCopyDoesNotAcceptNull()
    {
        Map<String, Integer> nullValue = new LinkedHashMap<>();
        nullValue.put("a", null);
        Map<String, Integer> nullKey = new LinkedHashMap<>();
        nullKey.put(null, 1);

        assertThatThrownBy(() -> OrderedCollections.mapCopyOf(nullValue)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> OrderedCollections.mapCopyOf(nullKey)).isInstanceOf(NullPointerException.class);
    }
}
