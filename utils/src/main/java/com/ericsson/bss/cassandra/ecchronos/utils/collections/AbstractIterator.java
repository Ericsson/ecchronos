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

import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * An iterator that makes its elements one at a time, so that a subclass only has to say what the next one is. It takes
 * care of {@link #hasNext()} and {@link #next()}: {@code hasNext()} can be called any number of times without using up
 * an element, and {@code next()} fails with {@link NoSuchElementException} at the end. It does not support
 * {@link #remove()}.
 *
 * @param <T> the type of elements returned by this iterator.
 */
public abstract class AbstractIterator<T> implements Iterator<T>
{
    private enum State
    {
        /** The next element is not computed yet. */
        NOT_READY,
        /** The next element is computed and waits in the iterator. */
        READY,
        /** There are no more elements. */
        DONE,
        /** {@link #computeNext()} threw, so the iterator can not tell what comes next. */
        FAILED
    }

    private State myState = State.NOT_READY;
    private T myNext;

    /**
     * Constructor for subclasses.
     */
    protected AbstractIterator()
    {
        // Nothing to set up.
    }

    /**
     * Computes the next element. It is called when an element is needed, and at most once for each of them.
     *
     * @return the next element, or the result of {@link #endOfData()} if there are no more.
     */
    protected abstract T computeNext();

    /**
     * Called by {@link #computeNext()} to say that there are no more elements. It must be returned from it.
     *
     * @return {@code null}, which {@code computeNext()} returns to end the iteration.
     */
    protected final T endOfData()
    {
        myState = State.DONE;
        return null;
    }

    @Override
    public final boolean hasNext()
    {
        if (myState == State.FAILED)
        {
            throw new IllegalStateException("The iterator failed to compute its next element");
        }
        if (myState == State.READY)
        {
            return true;
        }
        if (myState == State.DONE)
        {
            return false;
        }
        return tryToComputeNext();
    }

    private boolean tryToComputeNext()
    {
        myState = State.FAILED;
        myNext = computeNext();
        if (myState != State.DONE)
        {
            myState = State.READY;
            return true;
        }
        return false;
    }

    @Override
    public final T next()
    {
        if (!hasNext())
        {
            throw new NoSuchElementException();
        }
        myState = State.NOT_READY;
        return myNext;
    }

    /**
     * The next element, which stays the next one.
     *
     * @return the next element.
     * @throws NoSuchElementException if there are no more elements.
     */
    public final T peek()
    {
        if (!hasNext())
        {
            throw new NoSuchElementException();
        }
        return myNext;
    }

    /**
     * Not supported.
     *
     * @throws UnsupportedOperationException always.
     */
    @Override
    public final void remove()
    {
        throw new UnsupportedOperationException();
    }
}
