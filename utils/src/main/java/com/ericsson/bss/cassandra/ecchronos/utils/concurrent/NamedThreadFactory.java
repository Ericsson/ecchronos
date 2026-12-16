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
package com.ericsson.bss.cassandra.ecchronos.utils.concurrent;

import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A thread factory that gives its threads a name that is made from a format and a number that counts up from 0, such as
 * {@code "Refresher-%d"}, and optionally says if they are daemon threads. The threads are otherwise those of
 * {@link Executors#defaultThreadFactory()}.
 */
public final class NamedThreadFactory implements ThreadFactory
{
    private final ThreadFactory myDelegate = Executors.defaultThreadFactory();
    private final String myNameFormat;
    private final Boolean myDaemon;
    private final AtomicLong myCount = new AtomicLong(0);

    /**
     * Constructs a factory of threads that are not daemon threads, as those of the default thread factory.
     *
     * @param nameFormat the name of the threads, with {@code %d} for the number of the thread.
     */
    public NamedThreadFactory(final String nameFormat)
    {
        this(nameFormat, null);
    }

    /**
     * Constructs a factory of threads that are daemon threads or not.
     *
     * @param nameFormat the name of the threads, with {@code %d} for the number of the thread.
     * @param daemon whether the threads are daemon threads.
     */
    public NamedThreadFactory(final String nameFormat, final boolean daemon)
    {
        this(nameFormat, Boolean.valueOf(daemon));
    }

    private NamedThreadFactory(final String nameFormat, final Boolean daemon)
    {
        myNameFormat = Objects.requireNonNull(nameFormat, "Name format must be set");
        myDaemon = daemon;
        // Fails here, and not when the first thread is made, if the format cannot be used.
        threadName(0L);
    }

    private String threadName(final long number)
    {
        return String.format(Locale.ROOT, myNameFormat, number);
    }

    @Override
    public Thread newThread(final Runnable runnable)
    {
        Thread thread = myDelegate.newThread(runnable);
        thread.setName(threadName(myCount.getAndIncrement()));
        if (myDaemon != null)
        {
            thread.setDaemon(myDaemon);
        }
        return thread;
    }
}
