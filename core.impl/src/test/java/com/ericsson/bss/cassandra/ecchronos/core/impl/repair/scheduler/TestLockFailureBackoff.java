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

import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledJob;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.LockClientSaturationException;

import java.util.UUID;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

public class TestLockFailureBackoff
{
    @Test
    public void testSaturationBackoffRemainsActiveAfterManyConsecutiveTimeouts()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(1000L, null);
        UUID nodeID = UUID.randomUUID();

        for (int i = 0; i < 63; i++)
        {
            backoff.recordFailure(
                    job,
                    new LockClientSaturationException("client timeout"),
                    nodeID);
        }

        assertThat(backoff.isInBackoff(job)).isTrue();

        backoff.recordFailure(
                job,
                new LockClientSaturationException("client timeout"),
                nodeID);

        assertThat(backoff.isInBackoff(job)).isTrue();
    }

    private static final long RUN_INTERVAL_MS = 1_000_000L;
    // Time that may pass between recording a failure and reading what is left of the window.
    private static final long TOLERANCE_MS = 5_000L;

    @Test
    public void testIteratorFailureBacksTheJobOff()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);

        assertThat(backoff.isInBackoff(job)).isFalse();
        backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), UUID.randomUUID());

        assertThat(backoff.isInBackoff(job)).isTrue();
        assertThat(backoff.backoffRemainingInMs(job))
                .isBetween(RUN_INTERVAL_MS / 2 - TOLERANCE_MS, RUN_INTERVAL_MS);
    }

    @Test
    public void testIteratorFailuresInARowDoubleTheBackoff()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);
        UUID nodeID = UUID.randomUUID();

        long previousLowest = 0L;
        for (int failure = 1; failure <= 6; failure++)
        {
            backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);

            long multiplier = 1L << (failure - 1);
            long remaining = backoff.backoffRemainingInMs(job);
            assertThat(remaining).as("window after failure %s", failure)
                    .isBetween(multiplier * RUN_INTERVAL_MS / 2 - TOLERANCE_MS, multiplier * RUN_INTERVAL_MS);
            assertThat(multiplier * RUN_INTERVAL_MS / 2).isGreaterThan(previousLowest);
            previousLowest = multiplier * RUN_INTERVAL_MS / 2;
        }
    }

    @Test
    public void testIteratorFailureBackoffStopsGrowingAtTheCap()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);
        UUID nodeID = UUID.randomUUID();

        for (int failure = 1; failure <= 40; failure++)
        {
            backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);
        }

        assertThat(backoff.backoffRemainingInMs(job)).isBetween(
                LockFailureBackoff.MAX_SATURATION_BACKOFF_MULTIPLIER * RUN_INTERVAL_MS / 2 - TOLERANCE_MS,
                LockFailureBackoff.MAX_SATURATION_BACKOFF_MULTIPLIER * RUN_INTERVAL_MS);
    }

    @Test
    public void testAnIteratorThatWorksAgainStartsTheBackoffOver()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);
        UUID nodeID = UUID.randomUUID();
        for (int failure = 1; failure <= 5; failure++)
        {
            backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);
        }

        backoff.clearIteratorFailures(job);
        backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);

        assertThat(backoff.backoffRemainingInMs(job)).isLessThanOrEqualTo(RUN_INTERVAL_MS);
    }

    @Test
    public void testResetForgetsTheIteratorFailuresOfAJob()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);
        UUID nodeID = UUID.randomUUID();
        for (int failure = 1; failure <= 5; failure++)
        {
            backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);
        }

        backoff.reset(job);
        assertThat(backoff.isInBackoff(job)).isFalse();
        backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);

        assertThat(backoff.backoffRemainingInMs(job)).isLessThanOrEqualTo(RUN_INTERVAL_MS);
    }

    @Test
    public void testClearForgetsTheIteratorFailuresOfEveryJob()
    {
        ScheduledJob job = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);
        UUID nodeID = UUID.randomUUID();
        for (int failure = 1; failure <= 5; failure++)
        {
            backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);
        }

        backoff.clear();
        backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), nodeID);

        assertThat(backoff.backoffRemainingInMs(job)).isLessThanOrEqualTo(RUN_INTERVAL_MS);
    }

    @Test
    public void testIteratorFailuresOfOneJobDoNotBackAnotherOff()
    {
        ScheduledJob failing = mock(ScheduledJob.class);
        ScheduledJob other = mock(ScheduledJob.class);
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, null);

        backoff.recordIteratorFailure(failing, new IllegalStateException("no token map"), UUID.randomUUID());

        assertThat(backoff.isInBackoff(failing)).isTrue();
        assertThat(backoff.isInBackoff(other)).isFalse();
    }

    @Test
    public void testIteratorFailuresAreCounted()
    {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        LockFailureBackoff backoff = new LockFailureBackoff(RUN_INTERVAL_MS, registry);
        ScheduledJob job = mock(ScheduledJob.class);

        backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), UUID.randomUUID());
        backoff.recordIteratorFailure(job, new IllegalStateException("no token map"), UUID.randomUUID());

        assertThat(registry.counter(LockFailureBackoff.METRIC_JOB_ITERATOR_FAILURES).count()).isEqualTo(2.0);
        assertThat(registry.counter(LockFailureBackoff.METRIC_LOCK_UNAVAILABLE).count()).isEqualTo(0.0);
    }
}
