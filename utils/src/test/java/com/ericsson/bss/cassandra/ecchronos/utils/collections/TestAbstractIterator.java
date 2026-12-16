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
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class TestAbstractIterator
{
    /** Counts up to a limit and records how often an element was computed. */
    private static class Counting extends AbstractIterator<Integer>
    {
        private final int myLimit;
        private int myCurrent;
        private final AtomicInteger myComputed = new AtomicInteger();

        Counting(final int limit)
        {
            myLimit = limit;
        }

        @Override
        protected Integer computeNext()
        {
            myComputed.incrementAndGet();
            if (myCurrent >= myLimit)
            {
                return endOfData();
            }
            return myCurrent++;
        }
    }

    @Test
    public void testIteratesAllElementsInOrder()
    {
        List<Integer> elements = new ArrayList<>();
        new Counting(4).forEachRemaining(elements::add);

        assertThat(elements).containsExactly(0, 1, 2, 3);
    }

    @Test
    public void testHasNextDoesNotUseUpAnElement()
    {
        Counting iterator = new Counting(2);

        assertThat(iterator.hasNext()).isTrue();
        assertThat(iterator.hasNext()).isTrue();
        assertThat(iterator.hasNext()).isTrue();

        assertThat(iterator.next()).isZero();
        assertThat(iterator.myComputed.get()).as("computed once for the element").isEqualTo(1);
    }

    @Test
    public void testNextWithoutHasNextWorks()
    {
        Counting iterator = new Counting(2);

        assertThat(iterator.next()).isZero();
        assertThat(iterator.next()).isEqualTo(1);
        assertThat(iterator.hasNext()).isFalse();
    }

    @Test
    public void testAnEmptyIteratorHasNoElements()
    {
        Counting iterator = new Counting(0);

        assertThat(iterator.hasNext()).isFalse();
        assertThatThrownBy(iterator::next).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    public void testNextAtTheEndFailsAndComputeNextIsNotCalledAgain()
    {
        Counting iterator = new Counting(1);
        iterator.next();

        assertThatThrownBy(iterator::next).isInstanceOf(NoSuchElementException.class);
        assertThat(iterator.hasNext()).isFalse();
        assertThat(iterator.hasNext()).isFalse();
        assertThat(iterator.myComputed.get()).as("the end was computed once").isEqualTo(2);
    }

    @Test
    public void testPeekDoesNotUseUpTheElement()
    {
        Counting iterator = new Counting(2);

        assertThat(iterator.peek()).isZero();
        assertThat(iterator.peek()).isZero();
        assertThat(iterator.next()).isZero();
        assertThat(iterator.peek()).isEqualTo(1);
    }

    @Test
    public void testPeekAtTheEndFails()
    {
        assertThatThrownBy(() -> new Counting(0).peek()).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    public void testRemoveIsNotSupported()
    {
        Counting iterator = new Counting(2);
        iterator.next();

        assertThatThrownBy(iterator::remove).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testAnIteratorWhoseComputeNextThrowsCanNotBeUsedAgain()
    {
        Iterator<String> iterator = new AbstractIterator<>()
        {
            @Override
            protected String computeNext()
            {
                throw new IllegalArgumentException("broken");
            }
        };

        assertThatThrownBy(iterator::hasNext).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(iterator::hasNext).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(iterator::next).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testElementsCanBeNullOnlyAsTheEnd()
    {
        Iterator<String> iterator = new AbstractIterator<>()
        {
            @Override
            protected String computeNext()
            {
                return endOfData();
            }
        };

        assertThat(iterator.hasNext()).isFalse();
    }
}
