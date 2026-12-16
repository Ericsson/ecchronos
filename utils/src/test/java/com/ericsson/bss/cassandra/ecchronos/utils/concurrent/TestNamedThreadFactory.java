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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class TestNamedThreadFactory
{
    private static final Runnable NOTHING = () ->
    {
    };

    @Test
    public void testThreadsAreNumberedFromZero()
    {
        NamedThreadFactory factory = new NamedThreadFactory("Worker-%d");

        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("Worker-0");
        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("Worker-1");
        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("Worker-2");
    }

    @Test
    public void testFactoriesCountTheirOwnThreads()
    {
        NamedThreadFactory first = new NamedThreadFactory("A-%d");
        NamedThreadFactory second = new NamedThreadFactory("B-%d");

        first.newThread(NOTHING);
        first.newThread(NOTHING);

        assertThat(second.newThread(NOTHING).getName()).isEqualTo("B-0");
    }

    @Test
    public void testDaemonThreads()
    {
        assertThat(new NamedThreadFactory("D-%d", true).newThread(NOTHING).isDaemon()).isTrue();
    }

    @Test
    public void testThreadsThatAreNotDaemonThreads()
    {
        assertThat(new NamedThreadFactory("N-%d", false).newThread(NOTHING).isDaemon()).isFalse();
    }

    @Test
    public void testThreadsAreNotDaemonThreadsUnlessAskedTo() throws InterruptedException
    {
        NamedThreadFactory factory = new NamedThreadFactory("Default-%d");
        boolean[] fromDaemon = new boolean[1];
        Thread daemon = new Thread(() -> fromDaemon[0] = factory.newThread(NOTHING).isDaemon());
        daemon.setDaemon(true);

        daemon.start();
        daemon.join();

        // As for Executors.defaultThreadFactory(), also when a daemon thread makes them.
        assertThat(fromDaemon[0]).isFalse();
        assertThat(factory.newThread(NOTHING).isDaemon()).isFalse();
    }

    @Test
    public void testAFormatWithoutANumberIsUsedAsItIs()
    {
        NamedThreadFactory factory = new NamedThreadFactory("Single");

        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("Single");
        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("Single");
    }

    @Test
    public void testAnExecutorRunsOnThreadsOfTheFactory() throws Exception
    {
        ExecutorService executor = Executors.newSingleThreadExecutor(new NamedThreadFactory("Exec-%d", true));
        try
        {
            String name = executor.submit(() -> Thread.currentThread().getName()).get(10, TimeUnit.SECONDS);

            assertThat(name).isEqualTo("Exec-0");
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testAFormatThatCanNotBeUsedFailsAtOnce()
    {
        assertThatThrownBy(() -> new NamedThreadFactory("Bad-%q")).isInstanceOf(java.util.IllegalFormatException.class);
        assertThatThrownBy(() -> new NamedThreadFactory(null)).isInstanceOf(NullPointerException.class);
    }
}
