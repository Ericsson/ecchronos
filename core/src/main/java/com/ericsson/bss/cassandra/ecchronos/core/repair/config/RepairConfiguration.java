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
package com.ericsson.bss.cassandra.ecchronos.core.repair.config;

import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairParallelism;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

/**
 * Configuration for repair jobs, defining intervals, parallelism, unwind ratios, and alarm thresholds.
 * Instances are created via the {@link Builder}.
 */
public final class RepairConfiguration
{
    /** Constant indicating no unwind ratio is configured. */
    public static final double NO_UNWIND = 0.0d;
    /** Constant indicating a full repair with no sub-range splitting. */
    public static final long FULL_REPAIR_SIZE = Long.MAX_VALUE;

    private static final long DEFAULT_REPAIR_INTERVAL_IN_MS = TimeUnit.DAYS.toMillis(7);
    private static final long DEFAULT_REPAIR_WARNING_TIME_IN_MS = TimeUnit.DAYS.toMillis(8);
    private static final long DEFAULT_REPAIR_ERROR_TIME_IN_MS = TimeUnit.DAYS.toMillis(10);
    private static final RepairParallelism DEFAULT_REPAIR_PARALLELISM = RepairParallelism.PARALLEL;
    private static final RepairType DEFAULT_REPAIR_TYPE = RepairType.VNODE;
    private static final double DEFAULT_UNWIND_RATIO = NO_UNWIND;
    private static final long DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES = FULL_REPAIR_SIZE;

    private static final long DEFAULT_BACKOFF_IN_MS = TimeUnit.MINUTES.toMillis(30);
    private static final boolean DEFAULT_IGNORE_TWCS_TABLES = false;
    private static final long DEFAULT_INITIAL_DELAY_IN_MS = TimeUnit.DAYS.toMillis(1);
    /** Default number of repair intervals of history to read back when priming repair state at cold start (#1952). */
    private static final int DEFAULT_HISTORY_LOOKBACK_INTERVALS = 2;
    /** The default repair configuration with standard settings. */
    public static final RepairConfiguration DEFAULT = newBuilder().build();
    /** A disabled repair configuration with a zero interval. */
    public static final RepairConfiguration DISABLED = newBuilder()
            .withRepairInterval(0, TimeUnit.MILLISECONDS)
            .build();

    private final RepairParallelism myRepairParallelism;
    private final long myRepairIntervalInMs;
    private final long myRepairWarningTimeInMs;
    private final long myRepairErrorTimeInMs;
    private final double myRepairUnwindRatio;
    private final long myTargetRepairSizeInBytes;
    private final boolean myIgnoreTWCSTables;
    private final long myBackoffInMs;
    private final TimeUnit myPriorityGranularityUnit;

    private final RepairType myRepairType;

    private final long myInitialDelayInMs;
    private final int myHistoryLookbackIntervals;

    private final Set<String> myDataCenters;
    private final OptionalInt myRandomDataCenters;

    private RepairConfiguration(final Builder builder)
    {
        if (!builder.myDataCenters.isEmpty() && builder.myRandomDataCenters.isPresent())
        {
            throw new IllegalArgumentException(
                    "Datacenters and a number of random datacenters cannot both be configured");
        }
        myRepairParallelism = builder.myRepairParallelism;
        myRepairIntervalInMs = builder.myRepairIntervalInMs;
        myRepairWarningTimeInMs = builder.myRepairWarningTimeInMs;
        myRepairErrorTimeInMs = builder.myRepairErrorTimeInMs;
        myRepairUnwindRatio = builder.myRepairUnwindRatio;
        myTargetRepairSizeInBytes = builder.myTargetRepairSizeInBytes;
        myIgnoreTWCSTables = builder.myIgnoreTWCSTables;
        myBackoffInMs = builder.myBackoffInMs;
        myRepairType = builder.myRepairType;
        myPriorityGranularityUnit = builder.myPriorityGranularityUnit;
        myInitialDelayInMs = builder.myInitialDelayInMs;
        myHistoryLookbackIntervals = builder.myHistoryLookbackIntervals;
        myDataCenters = Collections.unmodifiableSet(new TreeSet<>(builder.myDataCenters));
        myRandomDataCenters = builder.myRandomDataCenters;
    }

    /**
     * Gets the priority granularity unit used for scheduling.
     *
     * @return the priority granularity time unit.
     */
    public TimeUnit getPriorityGranularityUnit()
    {
        return myPriorityGranularityUnit;
    }

    /**
     * Gets the parallelism type used for repairs.
     *
     * @return the repair parallelism.
     */
    public RepairParallelism getRepairParallelism()
    {
        return myRepairParallelism;
    }

    /**
     * Gets the repair interval in milliseconds.
     *
     * @return the repair interval in milliseconds.
     */
    public long getRepairIntervalInMs()
    {
        return myRepairIntervalInMs;
    }

    /**
     * Gets the initial delay in milliseconds before a new table job starts.
     *
     * @return the initial delay in milliseconds.
     */
    public long getInitialDelayInMs()
    {
        return myInitialDelayInMs;
    }

    /**
     * Gets the number of repair intervals of history to read back when priming repair state at cold start. A value
     * of {@code 0} disables history-based priming (an empty window), so tables appear never-repaired and honor the
     * initial delay. See issue #1952.
     *
     * @return the history lookback, in repair intervals.
     */
    public int getHistoryLookbackIntervals()
    {
        return myHistoryLookbackIntervals;
    }

    /**
     * The cold-start repair-history readback window, in milliseconds: {@code historyLookbackIntervals x
     * repairIntervalInMs}. Returns {@code 0} when history-based priming is disabled. See issue #1952.
     *
     * @return the cold-start lookback window in milliseconds.
     */
    public long getColdStartLookbackInMs()
    {
        return (long) myHistoryLookbackIntervals * myRepairIntervalInMs;
    }

    /**
     * Gets the time in milliseconds after which a warning alarm is raised if repair has not run.
     *
     * @return the repair warning time in milliseconds.
     */
    public long getRepairWarningTimeInMs()
    {
        return myRepairWarningTimeInMs;
    }

    /**
     * Gets the time in milliseconds after which an error alarm is raised if repair has not run.
     *
     * @return the repair error time in milliseconds.
     */
    public long getRepairErrorTimeInMs()
    {
        return myRepairErrorTimeInMs;
    }

    /**
     * Gets the unwind ratio used to spread out repairs over time.
     *
     * @return the repair unwind ratio.
     */
    public double getRepairUnwindRatio()
    {
        return myRepairUnwindRatio;
    }

    /**
     * Gets the target repair size in bytes for sub range repairs.
     *
     * @return the target repair size in bytes.
     */
    public long getTargetRepairSizeInBytes()
    {
        return myTargetRepairSizeInBytes;
    }

    /**
     * Gets the backoff time in milliseconds between repair runs.
     *
     * @return the backoff time in milliseconds.
     */
    public long getBackoffInMs()
    {
        return myBackoffInMs;
    }

    /**
     * Gets whether TWCS (TimeWindowCompactionStrategy) tables should be ignored for repair.
     *
     * @return true if TWCS tables should be ignored, false otherwise.
     */
    public boolean getIgnoreTWCSTables()
    {
        return myIgnoreTWCSTables;
    }

    /**
     * Gets the type of repair to perform.
     *
     * @return the repair type.
     */
    public RepairType getRepairType()
    {
        return myRepairType;
    }

    /**
     * Gets the datacenters a repair of type {@link RepairType#ALL_REPLICATED_RANGES} involves, besides the datacenter
     * of the node that runs it, which is always involved.
     *
     * @return the datacenter names, in order, or an empty set if no datacenters are configured.
     */
    public Set<String> getDataCenters()
    {
        return myDataCenters;
    }

    /**
     * Gets the number of datacenters, besides the datacenter of the node that runs the repair, that a repair of type
     * {@link RepairType#ALL_REPLICATED_RANGES} involves. They are selected at random from the datacenters the table is
     * replicated to, for each repair.
     *
     * @return the number of random datacenters, or empty if it is not configured.
     */
    public OptionalInt getRandomDataCenters()
    {
        return myRandomDataCenters;
    }

    /**
     * Whether the datacenters a repair involves are restricted, by a list of datacenters or by a number of random
     * datacenters. If not, a repair involves every datacenter the table is replicated to.
     *
     * @return true if the datacenters are restricted.
     */
    public boolean isDataCenterRestricted()
    {
        return !myDataCenters.isEmpty() || myRandomDataCenters.isPresent();
    }

    /**
     * Creates a new builder initialized with values from an existing configuration.
     *
     * @param from the repair configuration to copy values from.
     * @return a new builder instance.
     */
    public static Builder newBuilder(final RepairConfiguration from)
    {
        return new Builder(from);
    }

    /**
     * Creates a new builder with default values.
     *
     * @return a new builder instance.
     */
    public static Builder newBuilder()
    {
        return new Builder();
    }

    @Override
    public String toString()
    {
        return String.format(
                "RepairConfiguration(interval=%dms,"
                        + "initialDelay=%dms,"
                        + "warning=%dms,"
                        + "error=%dms,"
                        + "parallelism=%s,"
                        + "unwindRatio=%.2f,"
                        + "targetRepairSize=%d,"
                        + "ignoreTWCS=%b,"
                        + "backoff=%dms,"
                        + "repairType=%s,"
                        + "priorityGranularityUnit=%s,"
                        + "historyLookbackIntervals=%d,"
                        + "dataCenters=%s,"
                        + "randomDataCenters=%s))",
                myRepairIntervalInMs,
                myInitialDelayInMs,
                myRepairWarningTimeInMs,
                myRepairErrorTimeInMs,
                myRepairParallelism,
                myRepairUnwindRatio,
                myTargetRepairSizeInBytes,
                myIgnoreTWCSTables,
                myBackoffInMs,
                myRepairType,
                myPriorityGranularityUnit,
                myHistoryLookbackIntervals,
                myDataCenters,
                myRandomDataCenters);
    }

    @Override
    public boolean equals(final Object o)
    {
        if (this == o)
        {
            return true;
        }
        if (o == null || getClass() != o.getClass())
        {
            return false;
        }
        RepairConfiguration that = (RepairConfiguration) o;
        return myRepairIntervalInMs == that.myRepairIntervalInMs
                && myInitialDelayInMs == that.myInitialDelayInMs
                && myRepairWarningTimeInMs == that.myRepairWarningTimeInMs
                && myRepairErrorTimeInMs == that.myRepairErrorTimeInMs
                && Double.compare(that.myRepairUnwindRatio, myRepairUnwindRatio) == 0
                && myTargetRepairSizeInBytes == that.myTargetRepairSizeInBytes
                && myRepairParallelism == that.myRepairParallelism
                && myIgnoreTWCSTables == that.myIgnoreTWCSTables
                && myBackoffInMs == that.myBackoffInMs
                && myRepairType == that.myRepairType
                && myPriorityGranularityUnit == that.myPriorityGranularityUnit
                && myHistoryLookbackIntervals == that.myHistoryLookbackIntervals
                && Objects.equals(myDataCenters, that.myDataCenters)
                && Objects.equals(myRandomDataCenters, that.myRandomDataCenters);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(myRepairParallelism, myRepairIntervalInMs, myInitialDelayInMs, myRepairWarningTimeInMs,
                myRepairErrorTimeInMs, myRepairUnwindRatio, myTargetRepairSizeInBytes, myIgnoreTWCSTables,
                myBackoffInMs, myRepairType, myPriorityGranularityUnit, myHistoryLookbackIntervals, myDataCenters,
                myRandomDataCenters);
    }

    /**
     * Builder for constructing {@link RepairConfiguration} instances.
     */
    public static class Builder
    {
        private RepairParallelism myRepairParallelism = DEFAULT_REPAIR_PARALLELISM;
        private RepairType myRepairType = DEFAULT_REPAIR_TYPE;
        private long myRepairIntervalInMs = DEFAULT_REPAIR_INTERVAL_IN_MS;
        private long myRepairWarningTimeInMs = DEFAULT_REPAIR_WARNING_TIME_IN_MS;
        private long myRepairErrorTimeInMs = DEFAULT_REPAIR_ERROR_TIME_IN_MS;
        private double myRepairUnwindRatio = DEFAULT_UNWIND_RATIO;
        private long myTargetRepairSizeInBytes = DEFAULT_TARGET_REPAIR_SIZE_IN_BYTES;
        private long myBackoffInMs = DEFAULT_BACKOFF_IN_MS;
        private boolean myIgnoreTWCSTables = DEFAULT_IGNORE_TWCS_TABLES;
        private TimeUnit myPriorityGranularityUnit = TimeUnit.HOURS;


        private long myInitialDelayInMs = DEFAULT_INITIAL_DELAY_IN_MS;
        private int myHistoryLookbackIntervals = DEFAULT_HISTORY_LOOKBACK_INTERVALS;
        private Set<String> myDataCenters = Collections.emptySet();
        private OptionalInt myRandomDataCenters = OptionalInt.empty();

        /**
         * Constructor.
         */
        public Builder()
        {
            // empty
        }

        /**
         * Constructor using repair configuration.
         *
         * @param from Repair configuration.
         */
        public Builder(final RepairConfiguration from)
        {
            myRepairParallelism = from.getRepairParallelism();
            myRepairType = from.getRepairType();
            myRepairIntervalInMs = from.getRepairIntervalInMs();
            myInitialDelayInMs = from.getInitialDelayInMs();
            myRepairWarningTimeInMs = from.getRepairWarningTimeInMs();
            myRepairErrorTimeInMs = from.getRepairErrorTimeInMs();
            myRepairUnwindRatio = from.getRepairUnwindRatio();
            myTargetRepairSizeInBytes = from.getTargetRepairSizeInBytes();
            myIgnoreTWCSTables = from.getIgnoreTWCSTables();
            myBackoffInMs = from.getBackoffInMs();
            myPriorityGranularityUnit = from.getPriorityGranularityUnit();
            myHistoryLookbackIntervals = from.getHistoryLookbackIntervals();
            myDataCenters = from.getDataCenters();
            myRandomDataCenters = from.getRandomDataCenters();
        }

        /**
         * Set the parallelism type to use for repairs.
         *
         * @param parallelism The parallelism.
         * @return The builder
         */
        public Builder withParallelism(final RepairParallelism parallelism)
        {
            myRepairParallelism = parallelism;
            return this;
        }

        /**
         * Build with repairType.
         *
         * @param repairType The type of repair.
         * @return Builder
         */
        public Builder withRepairType(final RepairType repairType)
        {
            myRepairType = repairType;
            return this;
        }

        /**
         * Set the repair interval to use.
         *
         * @param repairInterval The repair interval.
         * @param timeUnit The time unit of the repair interval.
         * @return The builder
         */
        public Builder withRepairInterval(final long repairInterval, final TimeUnit timeUnit)
        {
            myRepairIntervalInMs = timeUnit.toMillis(repairInterval);
            return this;
        }

        /**
         * Set the initial delay period for a new table job.
         *
         * @param initialDelay The time to use as initial delay
         * @param timeUnit The time unit
         * @return The builder
         */
        public Builder withInitialDelay(final long initialDelay, final TimeUnit timeUnit)
        {
            myInitialDelayInMs = timeUnit.toMillis(initialDelay);
            return this;
        }

        /**
         * Set the number of repair intervals of history to read back when priming repair state at cold start. A
         * value of {@code 0} disables history-based priming. Negative values are treated as {@code 0}. See #1952.
         *
         * @param historyLookbackIntervals the history lookback, in repair intervals.
         * @return The builder
         */
        public Builder withHistoryLookbackIntervals(final int historyLookbackIntervals)
        {
            myHistoryLookbackIntervals = Math.max(0, historyLookbackIntervals);
            return this;
        }

        /**
         * Set the time used to wait after repair has been run.
         *
         * This is used to decrease the pressure repairs create by spreading out repairs over longer periods of time.
         *
         * @param repairUnwindRatio The ratio to use
         * @return The builder
         */
        public Builder withRepairUnwindRatio(final double repairUnwindRatio)
        {
            myRepairUnwindRatio = repairUnwindRatio;
            return this;
        }

        /**
         * Set the target repair size in bytes.
         *
         * This is used to perform sub range repairs within virtual nodes.
         * The sub ranges will be calculated based on how much data is in the table versus how large the target size
         * per repair session is.
         *
         * @param targetRepairSizeInBytes The target data per repair session
         * @return The builder
         */
        public Builder withTargetRepairSizeInBytes(final long targetRepairSizeInBytes)
        {
            myTargetRepairSizeInBytes = targetRepairSizeInBytes;
            return this;
        }

        /**
         * Set the time used to send a <b>warning</b> alarm that repair has not been running correctly.
         *
         * Normally this warning would be sent <b>before gc_grace_seconds</b> has passed to notify the
         * user that some action might need to be taken to continue.
         *
         * @param repairWarningTime The time to use
         * @param timeUnit The time unit
         * @return The builder
         * @see #withRepairErrorTime(long, TimeUnit)
         */
        public Builder withRepairWarningTime(final long repairWarningTime, final TimeUnit timeUnit)
        {
            myRepairWarningTimeInMs = timeUnit.toMillis(repairWarningTime);
            return this;
        }

        /**
         * Set the time used to send an <b>error</b> alarm that repair has not been running correctly.
         *
         * Normally this error would be sent <b>after gc_grace_seconds</b> has passed to notify the
         * user.
         *
         * @param repairErrorTime The time to use
         * @param timeUnit The time unit
         * @return The builder
         * @see #withRepairWarningTime(long, TimeUnit)
         */
        public Builder withRepairErrorTime(final long repairErrorTime, final TimeUnit timeUnit)
        {
            myRepairErrorTimeInMs = timeUnit.toMillis(repairErrorTime);
            return this;
        }

        /**
         * Build with ignore TWCS tables.
         *
         * @param ignore Ignore flag.
         * @return Builder
         */
        public Builder withIgnoreTWCSTables(final boolean ignore)
        {
            myIgnoreTWCSTables = ignore;
            return this;
        }

        /**
         * Build with backoff.
         *
         * @param backoff The backoff
         * @param timeUnit The timeunit for the backoff
         * @return Builder
         */
        public Builder withBackoff(final long backoff, final TimeUnit timeUnit)
        {
            myBackoffInMs = timeUnit.toMillis(backoff);
            return this;
        }

        /**
         * Build with Priority Granularity Unit for the scheduling job.
         *
         * @param unit The Priority Granularity Unit.
         * @return Builder
         */
        public Builder withPriorityGranularityUnit(final TimeUnit unit)
        {
            myPriorityGranularityUnit = unit;
            return this;
        }

        /**
         * Set the datacenters a repair of type {@link RepairType#ALL_REPLICATED_RANGES} involves, besides the
         * datacenter of the node that runs it, which is always involved. Datacenters the table is not replicated to
         * are ignored when the repair runs. Cannot be combined with {@link #withRandomDataCenters(int)}.
         *
         * @param dataCenters The datacenter names, or null or empty for no restriction by name.
         * @return The builder
         */
        public Builder withDataCenters(final Collection<String> dataCenters)
        {
            if (dataCenters == null)
            {
                myDataCenters = Collections.emptySet();
                return this;
            }
            for (String name : dataCenters)
            {
                if (name == null || name.isBlank())
                {
                    throw new IllegalArgumentException("A datacenter name cannot be blank: " + dataCenters);
                }
            }
            myDataCenters = new TreeSet<>(dataCenters);
            return this;
        }

        /**
         * Set the number of datacenters, besides the datacenter of the node that runs the repair, that a repair of
         * type {@link RepairType#ALL_REPLICATED_RANGES} involves. They are selected at random, for each repair, from
         * the datacenters the table is replicated to. With 0 only the datacenter of the node is involved, and if the
         * table is replicated to fewer datacenters than the number, all of them are. Cannot be combined with
         * {@link #withDataCenters(Collection)}.
         *
         * @param randomDataCenters The number of datacenters, 0 or more.
         * @return The builder
         */
        public Builder withRandomDataCenters(final int randomDataCenters)
        {
            if (randomDataCenters < 0)
            {
                throw new IllegalArgumentException("The number of random datacenters cannot be negative: "
                        + randomDataCenters);
            }
            myRandomDataCenters = OptionalInt.of(randomDataCenters);
            return this;
        }

        /**
         * Override the datacenters of this configuration with the ones a request asks for. Both the datacenters and
         * the number of random datacenters are replaced, so what the request gives wins whatever the configuration
         * had, also when the configuration had the other of the two. An empty selection changes nothing.
         *
         * @param override The datacenters the request asks for.
         * @return The builder
         */
        public Builder withDataCenterOverride(final DataCenterSelection override)
        {
            if (!override.isEmpty())
            {
                myDataCenters = override.getDataCenters();
                myRandomDataCenters = override.getRandomDataCenters();
            }
            return this;
        }

        /**
         * Build repair configuration.
         *
         * @return RepairConfiguration
         * @throws IllegalArgumentException if both datacenters and a number of random datacenters are set.
         */
        public RepairConfiguration build()
        {
            return new RepairConfiguration(this);
        }
    }
}
