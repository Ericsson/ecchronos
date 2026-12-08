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
package com.ericsson.bss.cassandra.ecchronos.core.impl.repair.scheduler;

import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.connection.DistributedNativeConnectionProvider;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.CASLockFactory;
import com.ericsson.bss.cassandra.ecchronos.core.impl.locks.SingleSessionRepairResourceFactory;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.RepairLockFactoryImpl;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.RunPolicy;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduleManager;
import com.ericsson.bss.cassandra.ecchronos.core.repair.scheduler.ScheduledJob;
import java.io.Closeable;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * ScheduleManager handles the run scheduler and update scheduler.
 */
// GodClass: the class is the one place that runs the jobs of a node and that owns the settings that can be changed at
// runtime, each of which is a trivial accessor, so the complexity is the number of settings, not tangled logic.
@SuppressWarnings("PMD.GodClass")
public final class ScheduleManagerImpl implements ScheduleManager, Closeable
{
    private static final Logger LOG = LoggerFactory.getLogger(ScheduleManagerImpl.class);

    static final long DEFAULT_RUN_DELAY_IN_MS = TimeUnit.SECONDS.toMillis(30);
    /** Default keep-alive time in seconds for the thread pool executor. */
    public static final int DEFAULT_KEEP_ALIVE_TIME = 60;
    /** Default timeout in minutes for awaiting executor termination. */
    public static final int DEFAULT_TIMEOUT = 5;
    /** Maximum consecutive task failures before a job is marked as FAILED. */
    static final int MAX_CONSECUTIVE_TASK_FAILURES = 5;
    /**
     * Upper bound on how many times a job may be force-refreshed and re-driven within a single session. This caps
     * the amortised refresh cost per session and guarantees the drain loop terminates even if a job keeps
     * reporting repairable work; real jobs stop earlier when their snapshot becomes empty.
     */
    static final int MAX_SESSION_REFRESH_REDRIVES = 50;
    /** No concurrency cap: the scheduler uses one thread per managed node. */
    public static final int UNBOUNDED_CONCURRENCY = Integer.MAX_VALUE;
    /**
     * If the number of managed nodes exceeds the available (cgroup-aware) CPUs by more than this factor, a startup
     * warning is emitted since the CPU-bound repair work is likely to oversubscribe the CPU quota (see #1850).
     */
    static final int OVERSUBSCRIPTION_WARN_FACTOR = 4;

    private final Map<UUID, ScheduledJobQueue> myQueue = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, ScheduledJob> currentExecutingJobs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, AtomicInteger> myConsecutiveFailures = new ConcurrentHashMap<>();
    private final Set<RunPolicy> myRunPolicies = Sets.newConcurrentHashSet();
    private final Map<UUID, ScheduledFuture<?>> myRunFuture = new ConcurrentHashMap<>();
    private final Map<UUID, JobRunTask> myRunTasks = new ConcurrentHashMap<>();
    private final CASLockFactory myLockFactory;
    private final RepairLockFactoryImpl myRepairLockFactory;
    private final DistributedNativeConnectionProvider myNativeConnectionProvider;
    private final LockFailureBackoff myLockFailureBackoff;
    private final SchedulerMetrics mySchedulerMetrics;

    private final ScheduledThreadPoolExecutor myExecutor;
    private final long myRunIntervalInMs;
    private volatile int myMaxConcurrency;
    private volatile long mySessionWindowInMs;
    private volatile long myCooldownInMs;
    private volatile boolean myLockSessionEnabled;
    private volatile boolean myForceRefreshEnabled;
    // Time source for session-window and cooldown calculations. Defaults to the system clock in production
    // (see Builder.withClock); swappable in tests so timing-dependent behaviour can be driven deterministically.
    private final AtomicReference<Clock> myClock;

    private ScheduleManagerImpl(final Builder builder)
    {
        Collection<UUID> nodeIDList = builder.myNodeIDList;
        myNativeConnectionProvider = builder.myNativeConnectionProvider;
        myMaxConcurrency = builder.myMaxConcurrency;
        int nodeCount = nodeIDList.size();
        int corePoolSize = resolveCorePoolSize(nodeCount);
        warnIfOversubscribed(nodeCount, corePoolSize);
        myExecutor  = new ScheduledThreadPoolExecutor(
                corePoolSize, new ThreadFactoryBuilder().setNameFormat("TaskExecutor-%d").build());
        myExecutor.setKeepAliveTime(DEFAULT_KEEP_ALIVE_TIME, TimeUnit.SECONDS);
        myExecutor.allowCoreThreadTimeOut(true);
        myLockFactory = builder.myLockFactory;
        myRepairLockFactory = new RepairLockFactoryImpl();
        myRunIntervalInMs = builder.myRunIntervalInMs;
        mySessionWindowInMs = builder.mySessionWindowInMs;
        myCooldownInMs = builder.myCooldownInMs;
        myLockSessionEnabled = builder.myLockSessionEnabled;
        myForceRefreshEnabled = builder.myForceRefreshEnabled;
        myClock = new AtomicReference<>(builder.myClock);
        myLockFailureBackoff = new LockFailureBackoff(myRunIntervalInMs, builder.myMeterRegistry);
        mySchedulerMetrics = new SchedulerMetrics(builder.myMeterRegistry);
    }

    /**
     * Resolve the executor core pool size: one thread per managed node, capped at the configured maximum
     * concurrency. A pool size of at least 1 is always returned so an empty node list still yields a valid pool.
     *
     * @param nodeCount the number of managed nodes.
     * @return the core pool size to use.
     */
    private int resolveCorePoolSize(final int nodeCount)
    {
        return Math.max(1, Math.min(nodeCount, myMaxConcurrency));
    }

    /**
     * Emit a startup warning when the managed-node count greatly exceeds the available (cgroup-aware) CPUs and no
     * concurrency cap is limiting the CPU-bound scheduler work, since this is likely to oversubscribe the CPU quota
     * and cause CFS throttling (see #1850).
     *
     * @param nodeCount the number of managed nodes.
     * @param corePoolSize the resolved executor core pool size.
     */
    private void warnIfOversubscribed(final int nodeCount, final int corePoolSize)
    {
        int availableProcessors = Runtime.getRuntime().availableProcessors();
        if (corePoolSize > (long) availableProcessors * OVERSUBSCRIPTION_WARN_FACTOR)
        {
            LOG.warn("Scheduler configured with {} concurrent TaskExecutor threads for {} managed nodes but only {} "
                    + "CPU(s) are available; CPU-bound repair work may oversubscribe the CPU quota and cause "
                    + "throttling. Consider lowering the managed-node count per instance or setting a concurrency "
                    + "cap.", corePoolSize, nodeCount, availableProcessors);
        }
    }

    /**
     * Whether the given throwable represents a client-side saturation lock failure (a CQL/driver timeout) rather
     * than cluster unavailability. Delegates to {@link LockFailureBackoff#isClientSaturation(Throwable)}.
     *
     * @param throwable the throwable to inspect.
     * @return true if a client saturation exception is found anywhere in the cause chain.
     */
    @VisibleForTesting
    static boolean isClientSaturation(final Throwable throwable)
    {
        return LockFailureBackoff.isClientSaturation(throwable);
    }

    /**
     * Create a ScheduledFuture for each of the nodes in the nodeIDList.
     * <p>
     * The first run of each node's {@code JobRunTask} is staggered across {@code [interval, 2*interval)} so that all
     * managed nodes do not fire their first scheduler pass at the same instant (which would concentrate the per-pass
     * repair-state refresh and CAS-lock load into a startup spike). Node 0 keeps the historical "first tick after one
     * interval" behaviour; later nodes are offset evenly. The multiplication is done before the division so the
     * per-node step does not truncate to zero with many nodes and a short interval. See issue #1897.
     *
     * @param nodeIDList the collection of node identifiers to create schedule futures for.
     */
    @Override
    public void createScheduleFutureForNodeIDList(final Collection<UUID> nodeIDList)
    {
        int nodeCount = nodeIDList.size();
        LOG.debug("Total nodes found: {}", nodeCount);
        int nodeIndex = 0;
        for (UUID nodeID : nodeIDList)
        {
            // nodeCount is >= 1 inside the loop, so the division is safe.
            long stagger = (long) nodeIndex * myRunIntervalInMs / nodeCount;
            scheduleRunTask(nodeID, myRunIntervalInMs + stagger);
            nodeIndex++;
        }
    }

    /**
     * Create a ScheduledFuture for  the nodeID.
     * @param nodeID the node identifier to create a schedule future for.
     */
    @Override
    public void createScheduleFutureForNode(final UUID nodeID)
    {
        scheduleRunTask(nodeID, myRunIntervalInMs);
    }

    /**
     * Schedule a node's {@link JobRunTask} with the given initial delay, growing the executor pool as needed.
     *
     * @param nodeID the node identifier.
     * @param initialDelayMs the initial delay before the first run, in milliseconds.
     */
    private void scheduleRunTask(final UUID nodeID, final long initialDelayMs)
    {
        myRunTasks.computeIfAbsent(nodeID, id ->
        {
            JobRunTask runTask = new JobRunTask(id);
            int requiredSize = resolveCorePoolSize(myRunTasks.size() + 1);
            if (myExecutor.getCorePoolSize() < requiredSize)
            {
                myExecutor.setCorePoolSize(requiredSize);
            }
            ScheduledFuture<?> scheduledFuture = myExecutor.schedule(runTask,
                    initialDelayMs,
                    TimeUnit.MILLISECONDS);
            myRunFuture.put(id, scheduledFuture);
            LOG.debug("JobRunTask created for node {} with initial delay {} ms", id, initialDelayMs);
            return runTask;
        });
    }
    @Override
    public String getCurrentJobStatus()
    {
        Set<Map.Entry<UUID, ScheduledJob>> jobs = currentExecutingJobs.entrySet();
        if (!jobs.isEmpty())
        {
            String result = "";
            for (Map.Entry<UUID, ScheduledJob> job : jobs)
            {
                result += job.getValue().getJobId() + " on node " + job.getKey() + ", ";
            }
            return result;
        }
        else
        {
            return "";
        }
    }

    /**
     * Get the current session window in milliseconds.
     * @return session window in ms
     */
    @Override
    public long getSessionWindowInMs()
    {
        return mySessionWindowInMs;
    }

    /**
     * Set the session window at runtime.
     * @param sessionWindowInMs new session window in milliseconds, must be greater than 0
     */
    @Override
    public void setSessionWindowInMs(final long sessionWindowInMs)
    {
        if (sessionWindowInMs <= 0)
        {
            throw new IllegalArgumentException("session_window must be > 0");
        }
        mySessionWindowInMs = sessionWindowInMs;
        LOG.info("Session window updated to {} ms", sessionWindowInMs);
    }

    /**
     * Get the current cooldown in milliseconds.
     * @return cooldown in ms
     */
    @Override
    public long getCooldownInMs()
    {
        return myCooldownInMs;
    }

    /**
     * Set the cooldown at runtime.
     * @param cooldownInMs new cooldown in milliseconds, must be greater than or equal to 0
     */
    @Override
    public void setCooldownInMs(final long cooldownInMs)
    {
        if (cooldownInMs < 0)
        {
            throw new IllegalArgumentException("cooldown must be >= 0");
        }
        myCooldownInMs = cooldownInMs;
        LOG.info("Cooldown updated to {} ms", cooldownInMs);
    }

    @Override
    public int getLocksPerResource()
    {
        return RepairLockFactoryImpl.getLocksPerResource();
    }

    @Override
    public void setLocksPerResource(final int locksPerResource)
    {
        RepairLockFactoryImpl.configure(locksPerResource);
    }

    @Override
    public int getSingleSessionLocksPerDataCenter()
    {
        return SingleSessionRepairResourceFactory.getDataCenterSlots();
    }

    @Override
    public void setSingleSessionLocksPerDataCenter(final int locksPerDataCenter)
    {
        SingleSessionRepairResourceFactory.configure(locksPerDataCenter);
        LOG.info("Datacenter locks of single session repair updated to {} slots", locksPerDataCenter);
    }

    @Override
    public int getMaxConcurrency()
    {
        return myMaxConcurrency == UNBOUNDED_CONCURRENCY ? 0 : myMaxConcurrency;
    }

    @Override
    public void setMaxConcurrency(final int maxConcurrency)
    {
        myMaxConcurrency = maxConcurrency < 1 ? UNBOUNDED_CONCURRENCY : maxConcurrency;
        // Resize the pool live. setCorePoolSize does not interrupt running tasks, so a lowered cap takes effect as
        // in-flight tasks complete; a raised cap applies to subsequently scheduled tasks.
        int corePoolSize = resolveCorePoolSize(myRunTasks.size());
        myExecutor.setCorePoolSize(corePoolSize);
        LOG.info("Scheduler max concurrency set to {} (executor core pool size now {})",
                getMaxConcurrency(), corePoolSize);
    }

    /**
     * Adds a run policy to the collection of run policies.
     *
     * @param runPolicy the {@link RunPolicy} to be added. Must not be {@code null}.
     * @return {@code true} if the run policy was added successfully; {@code false} if it was already present.
     */
    public boolean addRunPolicy(final RunPolicy runPolicy)
    {
        LOG.debug("Run policy {} added", runPolicy);
        return myRunPolicies.add(runPolicy);
    }

    /**
     * Removes a run policy from the collection of run policies.
     *
     * @param runPolicy the {@link RunPolicy} to be removed. Must not be {@code null}.
     * @return {@code true} if the run policy was successfully removed; {@code false} if it was not present.
     */

    public boolean removeRunPolicy(final RunPolicy runPolicy)
    {
        LOG.debug("Run policy {} removed", runPolicy);
        return myRunPolicies.remove(runPolicy);
    }

    @Override
    public void schedule(
            final UUID nodeID,
            final ScheduledJob job)
    {
        myQueue.computeIfAbsent(nodeID, k -> new ScheduledJobQueue(new DefaultJobComparator())).add(job);
    }

    @Override
    public void deschedule(final UUID nodeID, final ScheduledJob job)
    {
        ScheduledJobQueue queue = myQueue.get(nodeID);
        if (queue != null)
        {
            queue.remove(job);
        }
        myLockFailureBackoff.reset(job);
        myConsecutiveFailures.remove(job.getJobId());
    }

    @Override
    public void close()
    {
        for (ScheduledFuture<?> future : myRunFuture.values())
        {
            future.cancel(false);
        }
        myExecutor.shutdown();
        try
        {
            if (!myExecutor.awaitTermination(DEFAULT_TIMEOUT, TimeUnit.MINUTES))
            {
                LOG.warn("Executor did not terminate within timeout, forcing shutdown");
                myExecutor.shutdownNow();
            }
        }
        catch (InterruptedException e)
        {
            LOG.warn("Interrupted while waiting for executor termination", e);
            myExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        myRunFuture.clear();
        myRunTasks.clear();
        myQueue.clear();
        currentExecutingJobs.clear();
        myLockFailureBackoff.clear();
        myConsecutiveFailures.clear();
        myRunPolicies.clear();
    }

    @Override
    public void removeScheduleFutureForNode(final UUID nodeID)
    {
        ScheduledFuture<?> future = myRunFuture.remove(nodeID);
        if (future != null)
        {
            future.cancel(false);
        }
        myRunTasks.remove(nodeID);
        myQueue.remove(nodeID);
        myExecutor.setCorePoolSize(resolveCorePoolSize(myRunTasks.size()));
        LOG.info("Removed schedule future and queue for node {}", nodeID);
    }

    /**
     * Made available for testing.
     *
     * @param nodeID the node id to run jobs.
     */
    @VisibleForTesting
    public void run(final UUID nodeID)
    {
        myRunTasks.get(nodeID).runOnce();
    }

    /**
     * Made available for testing.
     *
     * @param nodeID the node id to get queue size.
     * @return int Queue size.
     */
    @VisibleForTesting
    public int getQueueSize(final UUID nodeID)
    {
        return myQueue.get(nodeID).size();
    }

    /**
     * Made available for testing.
     *
     * @return the current core pool size of the TaskExecutor.
     */
    @VisibleForTesting
    int getExecutorCorePoolSize()
    {
        return myExecutor.getCorePoolSize();
    }

    /**
     * Made available for testing.
     *
     * @param job the job to check.
     * @return true if the job is currently within a contention backoff window.
     */
    @VisibleForTesting
    boolean isInContentionBackoff(final ScheduledJob job)
    {
        return myLockFailureBackoff.isInBackoff(job);
    }

    /**
     * Made available for testing: clear the contention backoff window for a job so a subsequent pass retries it.
     *
     * @param job the job whose backoff to clear.
     */
    @VisibleForTesting
    void clearContentionBackoffForTesting(final ScheduledJob job)
    {
        myLockFailureBackoff.clearBackoff(job);
    }

    private Long validateJob(final ScheduledJob job, final Node node)
    {
        for (RunPolicy runPolicy : myRunPolicies)
        {
            long nextRun = runPolicy.validate(job, node);
            if (nextRun != -1L)
            {
                LOG.debug("Job {} rejected for {} ms by {}", job, nextRun, runPolicy);
                return nextRun;
            }
        }

        return -1L;
    }


    /**
     * Internal run task that is scheduled by the {@link ScheduleManagerImpl}.
     * <p>
     * Retrieves a job from the queue and tries to run it provided that it's possible to get the required locks.
     */
    private final class JobRunTask implements Runnable
    {
        private final UUID nodeID;
        private final JobRunExecutor myJobExecutor;
        private volatile long myCooldownUntil = 0;

        private JobRunTask(final UUID currentNodeID)
        {
            nodeID = currentNodeID;
            myJobExecutor = new JobRunExecutor(
                    nodeID,
                    () -> myNativeConnectionProvider.getNodes().get(nodeID),
                    myLockFailureBackoff,
                    mySchedulerMetrics,
                    myConsecutiveFailures,
                    ScheduleManagerImpl.this::validateJob,
                    myClock);
        }

        @Override
        public void run()
        {
            boolean hadWork = runOnce();
            reschedule(hadWork);
        }

        private boolean runOnce()
        {
            boolean hadWork = false;
            try
            {
                LOG.debug("In JobRunTask.run for Node {}", nodeID);
                if (myClock.get().millis() < myCooldownUntil)
                {
                    LOG.debug("Node {} in cooldown until {}", nodeID, myCooldownUntil);
                    return false;
                }
                if (myQueue.get(nodeID) != null)
                {
                    hadWork = tryRunNext();
                }
                else
                {
                    LOG.info("There is no ScheduledJob for this node {} to run ", nodeID);
                }
            }
            catch (Exception e)
            {
                LOG.error("Exception while running job in node {}", nodeID, e);
            }
            return hadWork;
        }

        private void reschedule(final boolean hadWork)
        {
            long delay;
            if (myClock.get().millis() < myCooldownUntil)
            {
                delay = myCooldownUntil - myClock.get().millis();
            }
            else if (hadWork)
            {
                delay = TimeUnit.SECONDS.toMillis(1);
            }
            else
            {
                delay = myRunIntervalInMs;
            }
            try
            {
                ScheduledFuture<?> future = ScheduleManagerImpl.this.myExecutor.schedule(this, delay, TimeUnit.MILLISECONDS);
                myRunFuture.put(nodeID, future);
            }
            catch (java.util.concurrent.RejectedExecutionException e)
            {
                LOG.debug("Scheduler shutting down, not rescheduling for node {}", nodeID);
            }
        }

        private boolean tryRunNext()
        {
            LOG.debug("Looking for Job for Node {}", nodeID);
            long tickStart = myClock.get().millis();
            boolean hadWork = false;

            List<ScheduledJob> candidates = new ArrayList<>();
            ScheduledJobQueue queue = myQueue.get(nodeID);
            long refreshStart = System.nanoTime();
            Iterator<ScheduledJob> jobIterator = queue.iterator(this::shouldRefreshJob);
            while (jobIterator.hasNext())
            {
                candidates.add(jobIterator.next());
            }
            mySchedulerMetrics.recordRefresh(System.nanoTime() - refreshStart, candidates.size());

            boolean hadRunnableWork = false;
            try
            {
                for (ScheduledJob next : candidates)
                {
                    if (myLockFailureBackoff.isInBackoff(next))
                    {
                        continue;
                    }
                    myLockFailureBackoff.clearBackoff(next);
                    if (validate(next))
                    {
                        hadRunnableWork = true;
                        currentExecutingJobs.put(nodeID, next);
                        hadWork = runSession(next, candidates);
                        break;
                    }
                    if (myClock.get().millis() - tickStart > myRunIntervalInMs)
                    {
                        break;
                    }
                }
            }
            finally
            {
                // Also when the pass fails, or the job would be shown as running until a later pass cleaned it up.
                currentExecutingJobs.remove(nodeID);
                mySchedulerMetrics.recordPassOutcome(hadWork, hadRunnableWork, nodeID);
            }
            return hadWork;
        }

        private boolean validate(final ScheduledJob job)
        {
            LOG.trace("Validating job {}", job);
            long rejectDelay = validateJob(job, myNativeConnectionProvider.getNodes().get(nodeID));
            if (rejectDelay != -1L)
            {
                job.setRunnableIn(rejectDelay);
                return false;
            }
            return true;
        }

        private boolean runSession(final ScheduledJob firstJob, final List<ScheduledJob> candidates)
        {
            long sessionStart = myClock.get().millis();
            boolean batched = myLockSessionEnabled;
            LOG.info("Session started for node {}, window={}ms, lockBatching={}",
                    nodeID, mySessionWindowInMs, batched);
            int tasksExecuted;

            try (SessionLockPool lockPool =
                    new SessionLockPool(myLockFactory, myRepairLockFactory, nodeID, batched))
            {
                tasksExecuted = myJobExecutor.executeJobTasks(
                        firstJob, sessionStart, lockPool, mySessionWindowInMs, myForceRefreshEnabled);

                if (withinSessionWindow(sessionStart))
                {
                    tasksExecuted += runRemainingJobsInSession(sessionStart, firstJob, lockPool, candidates);
                }
            }

            LOG.info("Session ended for node {}, executed {} tasks in {}ms",
                    nodeID, tasksExecuted, myClock.get().millis() - sessionStart);
            mySchedulerMetrics.recordPass(withinSessionWindow(sessionStart));
            applyCooldown(tasksExecuted);
            return tasksExecuted > 0;
        }

        private int runRemainingJobsInSession(
                final long sessionStart,
                final ScheduledJob excludeJob,
                final SessionLockPool lockPool,
                final List<ScheduledJob> candidates)
        {
            int tasksExecuted = 0;
            for (ScheduledJob job : candidates)
            {
                if (!withinSessionWindow(sessionStart))
                {
                    break;
                }
                if (shouldSkipJob(job, excludeJob))
                {
                    continue;
                }
                currentExecutingJobs.put(nodeID, job);
                tasksExecuted += myJobExecutor.executeJobTasks(
                        job, sessionStart, lockPool, mySessionWindowInMs, myForceRefreshEnabled);
            }
            return tasksExecuted;
        }

        private boolean shouldSkipJob(final ScheduledJob job, final ScheduledJob excludeJob)
        {
            if (job.equals(excludeJob))
            {
                return true;
            }
            if (myLockFailureBackoff.isInBackoff(job))
            {
                return true;
            }
            return !validate(job);
        }

        /**
         * Decides whether a job's (potentially expensive) state should be refreshed this pass.
         * <p>
         * Refreshing recomputes repair state and performs I/O, so jobs that cannot run this pass regardless of
         * their repair state are skipped. Only signals that do <strong>not</strong> depend on the refreshed repair
         * state are used here, so a job that could become runnable only after a refresh is never wrongly skipped:
         * <ul>
         *   <li>jobs within the scheduler's contention backoff window,</li>
         *   <li>jobs within their own run backoff window (for example after a failed run).</li>
         * </ul>
         *
         * @param job the job to consider.
         * @return true if the job should be refreshed this pass.
         */
        private boolean shouldRefreshJob(final ScheduledJob job)
        {
            if (myLockFailureBackoff.isInBackoff(job))
            {
                return false;
            }
            return !job.isInBackoff();
        }

        private void applyCooldown(final int tasksExecuted)
        {
            if (tasksExecuted > 0 && myCooldownInMs > 0)
            {
                myCooldownUntil = myClock.get().millis() + myCooldownInMs;
                LOG.debug("Node {} entering cooldown for {}ms", nodeID, myCooldownInMs);
            }
        }

        private boolean withinSessionWindow(final long sessionStart)
        {
            return myJobExecutor.withinSessionWindow(sessionStart, mySessionWindowInMs);
        }
    }

    /**
     * Create an instance of Builder to construct ScheduleManagerImpl.
     *
     * @return Builder
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Builder class to construct ScheduleManagerImpl.
     */
    public static class Builder
    {
        private static final long DEFAULT_SESSION_WINDOW_MS = TimeUnit.MINUTES.toMillis(5);
        private Collection<UUID> myNodeIDList;
        private CASLockFactory myLockFactory;
        private long myRunIntervalInMs = DEFAULT_RUN_DELAY_IN_MS;
        private long mySessionWindowInMs = DEFAULT_SESSION_WINDOW_MS;
        private long myCooldownInMs = 0;
        private DistributedNativeConnectionProvider myNativeConnectionProvider;
        private int myMaxConcurrency = UNBOUNDED_CONCURRENCY;
        private MeterRegistry myMeterRegistry;
        // Batched lock sessions are enabled by default to preserve the historical behaviour; the application wires
        // this from scheduler.lock_session.enabled (default true). Disable for per-task locking.
        private boolean myLockSessionEnabled = true;
        // Force-refresh re-drive within a session; wired from scheduler.lock_session.force_refresh. Disabled by
        // default to preserve the historical behaviour.
        private boolean myForceRefreshEnabled = false;
        // Time source for session-window and cooldown calculations. Defaults to the system clock; tests inject a
        // controllable clock via withClock to drive timing deterministically.
        private Clock myClock = Clock.systemDefaultZone();

        /**
         * Default constructor.
         */
        public Builder()
        {
            // Default constructor
        }

        /**
         * Build SchedulerManager with run interval.
         *
         * @param runInterval the interval to run a repair task
         * @param timeUnit the TimeUnit to specify the interval
         * @return Builder with run interval
         */
        public final Builder withRunInterval(final long runInterval, final TimeUnit timeUnit)
        {
            myRunIntervalInMs = timeUnit.toMillis(runInterval);
            return this;
        }

        /**
         * Build SchedulerManager with session window.
         *
         * @param sessionWindow the time window for batched lock sessions
         * @param timeUnit the TimeUnit to specify the window
         * @return Builder with session window
         */
        public final Builder withSessionWindow(final long sessionWindow, final TimeUnit timeUnit)
        {
            mySessionWindowInMs = timeUnit.toMillis(sessionWindow);
            return this;
        }

        /**
         * Build SchedulerManager with cooldown.
         *
         * @param cooldown the cooldown after a batched session
         * @param timeUnit the TimeUnit to specify the cooldown
         * @return Builder with cooldown
         */
        public final Builder withCooldown(final long cooldown, final TimeUnit timeUnit)
        {
            myCooldownInMs = timeUnit.toMillis(cooldown);
            return this;
        }

        /**
         * Build SchedulerManager with run interval.
         *
         * @param nodeIDList the interval to run a repair task
         * @return Builder with nodes list
         */
        public Builder withNodeIDList(final Collection<UUID> nodeIDList)
        {
            myNodeIDList = nodeIDList;
            return this;
        }

        /**
         * Build ScheduleManager with a maximum concurrency cap on the CPU-bound TaskExecutor pool.
         * <p>
         * By default the pool uses one thread per managed node. On CPU-constrained deployments this can
         * oversubscribe the CPU quota; setting a cap bounds the number of concurrent CPU-bound scheduler threads
         * regardless of node count (see #1850). Values less than 1 are treated as {@link #UNBOUNDED_CONCURRENCY}.
         *
         * @param maxConcurrency the maximum number of concurrent TaskExecutor threads.
         * @return Builder with the concurrency cap set.
         */
        public final Builder withMaxConcurrency(final int maxConcurrency)
        {
            myMaxConcurrency = maxConcurrency < 1 ? UNBOUNDED_CONCURRENCY : maxConcurrency;
            return this;
        }

        /**
         * Build ScheduleManager with a meter registry for lock-failure metrics. Optional; when not set no metrics
         * are recorded. Enables the {@code ecc.lock.saturation.timeouts} and {@code ecc.lock.unavailable} counters
         * that distinguish client-side saturation from cluster unavailability (see #1852).
         *
         * @param meterRegistry the meter registry, may be {@code null}.
         * @return Builder with the meter registry set.
         */
        public final Builder withMeterRegistry(final MeterRegistry meterRegistry)
        {
            myMeterRegistry = meterRegistry;
            return this;
        }

        /**
         * Sets the {@link CASLockFactory}.
         *
         * @param lockFactory The {@link CASLockFactory} to be used.
         *                    Must not be {@code null}.
         * @return The current {@code Builder} instance, allowing for method chaining.
         */
        public final Builder withLockFactory(final CASLockFactory lockFactory)
        {
            myLockFactory = lockFactory;
            return this;
        }

        /**
         * Build SchedulerManager with native connection provider.
         *
         * @param nativeConnectionProvider the native connection provider
         * @return Builder with native connection provider
         */
        public Builder withNativeConnectionProvider(final DistributedNativeConnectionProvider nativeConnectionProvider)
        {
            myNativeConnectionProvider = nativeConnectionProvider;
            return this;
        }

        /**
         * Build ScheduleManager with batched lock sessions enabled or disabled.
         * <p>
         * When enabled (the default), a repair session holds the distributed locks for the replica resources it
         * touches for the duration of the session window, reusing shared resource locks across tasks. When
         * disabled, the scheduler acquires and releases the distributed lock per task (sidecar semantics), holding
         * a replica-set lock only for the duration of a single task; this maximises cross-node concurrency for a
         * standalone instance managing many nodes at the cost of more frequent lock acquisitions.
         *
         * @param lockSessionEnabled {@code true} to batch locks for the session window; {@code false} for per-task
         *                           lock acquire/release.
         * @return Builder with the lock-session mode set.
         */
        public final Builder withLockSessionEnabled(final boolean lockSessionEnabled)
        {
            myLockSessionEnabled = lockSessionEnabled;
            return this;
        }

        /**
         * Build ScheduleManager with a specific time source for session-window and cooldown calculations.
         * Testing only; production uses the default system clock.
         *
         * @param clock the clock to use.
         * @return Builder with the clock set.
         */
        @VisibleForTesting
        Builder withClock(final Clock clock)
        {
            myClock = clock;
            return this;
        }

        /**
         * Build ScheduleManager with the force-refresh re-drive enabled or disabled.
         * <p>
         * When enabled, a repair session that drains a job's current task snapshot within the window forces a
         * repair-state refresh and continues the job in the same session (while it still reports repairable work),
         * instead of leaving the node idle until the next throttled refresh. Disabled by default for backward
         * compatibility.
         *
         * @param forceRefreshEnabled {@code true} to enable force-refresh re-drive; {@code false} for the
         *                            historical behaviour.
         * @return Builder with the force-refresh mode set.
         */
        public final Builder withForceRefreshEnabled(final boolean forceRefreshEnabled)
        {
            myForceRefreshEnabled = forceRefreshEnabled;
            return this;
        }

        /**
         * Build SchedulerManager with the provided configuration.
         *
         * @return ScheduleManagerImpl with provided configuration.
         */
        public final ScheduleManagerImpl build()
        {
            return new ScheduleManagerImpl(this);
        }
    }
}

