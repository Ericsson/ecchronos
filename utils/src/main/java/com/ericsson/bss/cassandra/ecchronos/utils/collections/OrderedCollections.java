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

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable sets and maps that keep the order of their elements, which {@link Set#of} and {@link Map#of} do not: their
 * order differs between runs of the JVM. Use them where the order can be seen, for example in the order that replicas
 * are listed or locked, and {@link Set#copyOf} or {@link java.util.List#copyOf} where it can not. Like those, they do
 * not accept {@code null} elements, keys or values.
 */
public final class OrderedCollections
{
    private OrderedCollections()
    {
        // Utility class.
    }

    /**
     * A set of the given elements, in the order given, without duplicates.
     *
     * @param elements the elements.
     * @param <E> the type of elements.
     * @return an unmodifiable set.
     */
    @SafeVarargs
    public static <E> Set<E> setOf(final E... elements)
    {
        Set<E> set = new LinkedHashSet<>();
        for (E element : elements)
        {
            set.add(Objects.requireNonNull(element, "Elements must not be null"));
        }
        return Collections.unmodifiableSet(set);
    }

    /**
     * A copy of a collection as a set, in the iteration order of the collection, without duplicates.
     *
     * @param elements the elements.
     * @param <E> the type of elements.
     * @return an unmodifiable set.
     */
    public static <E> Set<E> setCopyOf(final Collection<? extends E> elements)
    {
        Set<E> set = new LinkedHashSet<>();
        for (E element : elements)
        {
            set.add(Objects.requireNonNull(element, "Elements must not be null"));
        }
        return Collections.unmodifiableSet(set);
    }

    /**
     * A copy of a map, in the iteration order of the map.
     *
     * @param map the map.
     * @param <K> the type of keys.
     * @param <V> the type of values.
     * @return an unmodifiable map.
     */
    public static <K, V> Map<K, V> mapCopyOf(final Map<? extends K, ? extends V> map)
    {
        Map<K, V> copy = new LinkedHashMap<>();
        for (Map.Entry<? extends K, ? extends V> entry : map.entrySet())
        {
            copy.put(Objects.requireNonNull(entry.getKey(), "Keys must not be null"),
                    Objects.requireNonNull(entry.getValue(), "Values must not be null"));
        }
        return Collections.unmodifiableMap(copy);
    }
}
