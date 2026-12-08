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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.connection.DistributedNativeConnectionProvider;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.CASLockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.DummyLock;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledJob;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledTask;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.TaskExecutionResult;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.LockException;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

/**
 * A job whose iterator throws, for example because the replicas of its table cannot be read, must not stop the other
 * jobs of the node, and must not be shown as the job that is running (#2030).
 */
@RunWith(MockitoJUnitRunner.Silent.class)
public class TestScheduleManagerIteratorFailure
{
    @Mock
    private CASLockFactory myLockFactory;
    @Mock
    private DistributedNativeConnectionProvider myNativeConnectionProvider;
    @Mock
    private Node node1;

    private final UUID nodeID1 = UUID.randomUUID();
    private final Collection<UUID> myNodes = Collections.singletonList(nodeID1);

    private ScheduleManagerImpl myScheduler;

    @Before
    public void startup() throws LockException
    {
        Map<UUID, Node> nodeMap = Map.of(nodeID1, node1);
        when(myNativeConnectionProvider.getNodes()).thenReturn(nodeMap);
        when(myLockFactory.tryLock(any(), anyString(), anyInt(), anyMap(), any())).thenReturn(new DummyLock());
        myScheduler = ScheduleManagerImpl.builder()
                .withNodeIDList(myNodes)
                .withNativeConnectionProvider(myNativeConnectionProvider)
                .withLockFactory(myLockFactory)
                .withSessionWindow(5, TimeUnit.MINUTES)
                .build();
        myScheduler.createScheduleFutureForNodeIDList(myNodes);
    }

    @After
    public void cleanup()
    {
        myScheduler.close();
    }

    @Test
    public void testJobsAfterAJobWhoseIteratorThrowsAreRun()
    {
        ThrowingJob failing = new ThrowingJob(nodeID1);
        DummyJob other = new DummyJob(ScheduledJob.Priority.LOW, nodeID1);
        myScheduler.schedule(nodeID1, failing);
        myScheduler.schedule(nodeID1, other);

        myScheduler.run(nodeID1);

        assertThat(failing.calls()).isEqualTo(1);
        assertThat(other.hasRun()).as("the job after the failing one ran in the same pass").isTrue();
    }

    @Test
    public void testAJobWhoseIteratorThrowsIsNotTriedAgainWhileItIsBackedOff()
    {
        ThrowingJob failing = new ThrowingJob(nodeID1);
        DummyJob other = new DummyJob(ScheduledJob.Priority.LOW, nodeID1);
        myScheduler.schedule(nodeID1, failing);
        myScheduler.schedule(nodeID1, other);

        for (int pass = 0; pass < 5; pass++)
        {
            myScheduler.run(nodeID1);
        }

        assertThat(failing.calls()).isEqualTo(1);
        assertThat(myScheduler.isInContentionBackoff(failing)).isTrue();
        assertThat(failing.getState()).as("it is backed off, not failed").isNotEqualTo(ScheduledJob.State.FAILED);
    }

    @Test
    public void testAJobWhoseIteratorThrowsIsNotShownAsRunning()
    {
        ThrowingJob failing = new ThrowingJob(nodeID1);
        myScheduler.schedule(nodeID1, failing);

        myScheduler.run(nodeID1);

        assertThat(myScheduler.getCurrentJobStatus()).isEmpty();
    }

    @Test
    public void testAJobIsNotShownAsRunningWhenThePassFailsAfterItWasChosen()
    {
        RefreshFailingJob failing = new RefreshFailingJob(nodeID1);
        myScheduler.schedule(nodeID1, failing);

        myScheduler.run(nodeID1);

        assertThat(failing.executed()).as("the pass got as far as running its task").isTrue();
        assertThat(myScheduler.getCurrentJobStatus()).isEmpty();
    }

    @Test
    public void testAJobWhoseIteratorWorksAgainRuns()
    {
        ThrowingJob job = new ThrowingJob(nodeID1);
        myScheduler.schedule(nodeID1, job);
        myScheduler.run(nodeID1);
        assertThat(job.hasRun()).isFalse();

        job.recover();
        myScheduler.clearContentionBackoffForTesting(job);
        myScheduler.run(nodeID1);

        assertThat(job.hasRun()).isTrue();
        assertThat(myScheduler.isInContentionBackoff(job)).isFalse();
    }

    private static ScheduledJob.Configuration configuration()
    {
        return new ScheduledJob.ConfigurationBuilder()
                .withPriority(ScheduledJob.Priority.HIGH)
                .withRunInterval(1, TimeUnit.SECONDS)
                .build();
    }

    /** A job with the highest priority, so it is the first one chosen, whose iterator throws until it recovers. */
    private static class ThrowingJob extends ScheduledJob
    {
        private final AtomicInteger myCalls = new AtomicInteger();
        private volatile boolean myRecovered;
        private volatile boolean myHasRun;

        ThrowingJob(final UUID nodeID)
        {
            super(configuration(), nodeID);
        }

        int calls()
        {
            return myCalls.get();
        }

        boolean hasRun()
        {
            return myHasRun;
        }

        void recover()
        {
            myRecovered = true;
        }

        @Override
        public Iterator<ScheduledTask> iterator()
        {
            myCalls.incrementAndGet();
            if (!myRecovered)
            {
                throw new IllegalStateException("The replicas of the table cannot be read");
            }
            return List.<ScheduledTask>of(new ScheduledTask()
            {
                @Override
                public TaskExecutionResult execute(final UUID nodeID)
                {
                    myHasRun = true;
                    return TaskExecutionResult.SUCCESS;
                }

                @Override
                public void cleanup()
                {
                    // NOOP
                }
            }).iterator();
        }
    }

    /** A job whose task runs, and whose state cannot be refreshed afterwards, which fails the rest of the pass. */
    private static class RefreshFailingJob extends ScheduledJob
    {
        private volatile boolean myExecuted;

        RefreshFailingJob(final UUID nodeID)
        {
            super(configuration(), nodeID);
        }

        boolean executed()
        {
            return myExecuted;
        }

        @Override
        public Iterator<ScheduledTask> iterator()
        {
            return List.<ScheduledTask>of(new ScheduledTask()
            {
                @Override
                public TaskExecutionResult execute(final UUID nodeID)
                {
                    myExecuted = true;
                    return TaskExecutionResult.SUCCESS;
                }

                @Override
                public void cleanup()
                {
                    // NOOP
                }
            }).iterator();
        }

        @Override
        public void refreshState()
        {
            if (myExecuted)
            {
                throw new IllegalStateException("The state cannot be refreshed");
            }
        }
    }
}
