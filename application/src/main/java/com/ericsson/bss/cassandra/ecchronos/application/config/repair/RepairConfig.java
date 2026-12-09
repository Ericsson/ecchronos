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
package com.ericsson.bss.cassandra.ecchronos.application.config.repair;

import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.utils.converter.UnitConverter;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Configuration for table repair scheduling parameters. */
public class RepairConfig
{
    private static final Logger LOG = LoggerFactory.getLogger(RepairConfig.class);

    private static final int DAYS_INTERVAL = 7;
    private static final int BACKOFF_MINUTES = 30;
    private static final int DAYS_INITIAL_DELAY = 1;
    private static final int DAYS_WARNING = 8;
    private static final int DAYS_ERROR = 10;
    /** Default cold-start history lookback in repair intervals; only GlobalRepairConfig overrides it (#1952). */
    private static final int DEFAULT_HISTORY_LOOKBACK_INTERVALS = 2;

    private Interval myRepairInterval = new Interval(DAYS_INTERVAL, TimeUnit.DAYS);
    private Alarm myAlarm = new Alarm(new Interval(DAYS_WARNING, TimeUnit.DAYS),
            new Interval(DAYS_ERROR, TimeUnit.DAYS));
    private double myUnwindRatio = 0.0d;
    private long mySizeTarget = RepairConfiguration.FULL_REPAIR_SIZE;
    private Interval myBackoff = new Interval(BACKOFF_MINUTES, TimeUnit.MINUTES);
    private boolean myIgnoreTwcsTables = false;
    private RepairType myRepairType = RepairType.VNODE;
    private List<String> myDataCenters = new ArrayList<>();
    private Integer myRandomDataCenters;

    private Priority myPriority = new Priority();

    private Interval myInitialDelay = new Interval(DAYS_INITIAL_DELAY, TimeUnit.DAYS);

    private HungRepairRecoveryConfig myHungRepairRecovery = new HungRepairRecoveryConfig();

    private OnDemandRetryConfig myOnDemandRetry = new OnDemandRetryConfig();

    /** Default constructor. */
    public RepairConfig()
    {
    }

    /**
     * Returns the priority.
     * @return the priority
     */
    public final Priority getPriority()
    {
        return  myPriority;
    }

    /**
     * Sets the priority.
     * @param priority the job priority value
     */
    @JsonProperty("priority")
    public final void setPriority(final Priority priority)
    {
        myPriority = priority;
    }

    /**
     * Returns the repair interval.
     * @return the repair interval
     */
    @JsonProperty("interval")
    public final Interval getRepairInterval()
    {
        return myRepairInterval;
    }

    /**
     * Sets the repair interval.
     * @param repairInterval the repair interval
     */
    @JsonProperty("interval")
    public final void setRepairInterval(final Interval repairInterval)
    {
        myRepairInterval = repairInterval;
    }

    /**
     * Returns the alarm.
     * @return the alarm
     */
    @JsonProperty("alarm")
    public final Alarm getAlarm()
    {
        return myAlarm;
    }

    /**
     * Sets the alarm.
     * @param alarm the alarm configuration
     */
    @JsonProperty("alarm")
    public final void setAlarm(final Alarm alarm)
    {
        myAlarm = alarm;
    }

    /**
     * Returns the hung repair session recovery configuration.
     * @return the hung repair recovery configuration
     */
    @JsonProperty("hung_repair_recovery")
    public final HungRepairRecoveryConfig getHungRepairRecovery()
    {
        return myHungRepairRecovery;
    }

    /**
     * Sets the hung repair session recovery configuration.
     * @param hungRepairRecovery the hung repair recovery configuration
     */
    @JsonProperty("hung_repair_recovery")
    public final void setHungRepairRecovery(final HungRepairRecoveryConfig hungRepairRecovery)
    {
        myHungRepairRecovery = hungRepairRecovery;
    }

    /**
     * Returns the on-demand repair retry configuration.
     * @return the on-demand retry configuration
     */
    @JsonProperty("on_demand_retry")
    public final OnDemandRetryConfig getOnDemandRetry()
    {
        return myOnDemandRetry;
    }

    /**
     * Sets the on-demand repair retry configuration.
     * @param onDemandRetry the on-demand retry configuration
     */
    @JsonProperty("on_demand_retry")
    public final void setOnDemandRetry(final OnDemandRetryConfig onDemandRetry)
    {
        myOnDemandRetry = onDemandRetry;
    }

    /**
     * Sets the unwind ratio.
     * @param unwindRatio the unwind ratio
     */
    @JsonProperty("unwind_ratio")
    public final void setUnwindRatio(final double unwindRatio)
    {
        myUnwindRatio = unwindRatio;
    }

    /**
     * Sets the size target.
     * @param sizeTarget the size target
     */
    @JsonProperty("size_target")
    public final void setSizeTarget(final String sizeTarget)
    {
        if (sizeTarget == null)
        {
            mySizeTarget = RepairConfiguration.FULL_REPAIR_SIZE;
        }
        else
        {
            mySizeTarget = UnitConverter.toBytes(sizeTarget);
        }
    }

    /**
     * Returns the configured target repair size in bytes, or {@link RepairConfiguration#FULL_REPAIR_SIZE} when no
     * size target is configured (the default, meaning tables repair as a single full range).
     *
     * <p>Deliberately not annotated with {@code @JsonProperty}: the YAML property {@code size_target} is a human
     * readable string (e.g. {@code 100m}) handled by {@link #setSizeTarget(String)}, whereas this getter returns the
     * resolved byte count.
     *
     * @return the target repair size in bytes.
     */
    public final long getSizeTarget()
    {
        return mySizeTarget;
    }

    /**
     * Returns whether a non-default {@code size_target} is configured, i.e. whether target-size sub-range splitting
     * is in use for this configuration. This is what drives the periodic table-size (liveDiskSpaceUsed) JMX fetch,
     * independently of {@code statistics.enabled}. See issue #1968.
     *
     * @return {@code true} if a size target other than {@link RepairConfiguration#FULL_REPAIR_SIZE} is configured.
     */
    public final boolean isSizeTargetConfigured()
    {
        return mySizeTarget != RepairConfiguration.FULL_REPAIR_SIZE;
    }

    /**
     * Returns the backoff.
     * @return the backoff
     */
    @JsonProperty("backoff")
    public final Interval getBackoff()
    {
        return myBackoff;
    }

    /**
     * Sets the backoff.
     * @param backoff the backoff delay between retries
     */
    @JsonProperty("backoff")
    public final void setBackoff(final Interval backoff)
    {
        myBackoff = backoff;
    }

    /**
     * Returns the ignore TWCS tables.
     * @return the ignore TWCS tables
     */
    @JsonProperty("ignore_twcs_tables")
    public final boolean getIgnoreTWCSTables()
    {
        return myIgnoreTwcsTables;
    }

    /**
     * Sets the ignore TWCS tables.
     * @param ignoreTWCSTables the ignore TWCS tables
     */
    @JsonProperty("ignore_twcs_tables")
    public final void setIgnoreTwcsTables(final boolean ignoreTWCSTables)
    {
        myIgnoreTwcsTables = ignoreTWCSTables;
    }

    /**
     * Returns the repair type.
     * @return the repair type
     */
    @JsonProperty("repair_type")
    public final RepairType getRepairType()
    {
        return myRepairType;
    }

    /**
     * Sets the repair type.
     * @param repairType the repair type
     */
    @JsonProperty("repair_type")
    public final void setRepairType(final String repairType)
    {
        myRepairType = RepairType.valueOf(repairType.toUpperCase(Locale.US));
    }

    /**
     * Returns the datacenters a repair of type all_replicated_ranges involves, besides the datacenter of the node
     * that runs it.
     * @return the datacenter names, empty if none are configured
     */
    @JsonProperty("datacenters")
    public final List<String> getDataCenters()
    {
        return myDataCenters;
    }

    /**
     * Sets the datacenters a repair of type all_replicated_ranges involves, besides the datacenter of the node that
     * runs it.
     * @param dataCenters the datacenter names
     */
    @JsonProperty("datacenters")
    public final void setDataCenters(final List<String> dataCenters)
    {
        myDataCenters = dataCenters == null ? new ArrayList<>() : new ArrayList<>(dataCenters);
    }

    /**
     * Returns the number of datacenters, besides the datacenter of the node that runs the repair, that a repair of
     * type all_replicated_ranges involves, selected at random for each repair.
     * @return the number of random datacenters, or null if it is not configured
     */
    @JsonProperty("random_datacenters")
    public final Integer getRandomDataCenters()
    {
        return myRandomDataCenters;
    }

    /**
     * Sets the number of datacenters, besides the datacenter of the node that runs the repair, that a repair of type
     * all_replicated_ranges involves, selected at random for each repair.
     * @param randomDataCenters the number of random datacenters
     */
    @JsonProperty("random_datacenters")
    public final void setRandomDataCenters(final Integer randomDataCenters)
    {
        myRandomDataCenters = randomDataCenters;
    }

    /**
     * Validates the current state.
     * @param repairConfigType the repair config type
     */
    public final void validate(final String repairConfigType)
    {
        DataCenterSettings.validate(repairConfigType, myRepairType, myDataCenters, myRandomDataCenters);

        long repairIntervalSeconds = myRepairInterval.getInterval(TimeUnit.SECONDS);
        long warningIntervalSeconds = myAlarm.getWarningInverval().getInterval(TimeUnit.SECONDS);
        long initialDelaySeconds = myInitialDelay.getInterval(TimeUnit.SECONDS);

        if (repairIntervalSeconds <= 0)
        {
            throw new IllegalArgumentException(String.format("""
                %s repair interval must be greater than 0.\
                 Current repair interval: %d seconds.\
                 To disable repair of a table, use 'enabled: false'\
                """,
                    repairConfigType,
                    repairIntervalSeconds));
        }

        if (repairIntervalSeconds >= warningIntervalSeconds)
        {
            throw new IllegalArgumentException(String.format("""
                %s repair interval must be shorter than warning interval.\
                 Current repair interval: %d seconds, warning interval: %d seconds\
                """,
                    repairConfigType,
                    repairIntervalSeconds,
                    warningIntervalSeconds));
        }

        if (repairIntervalSeconds < initialDelaySeconds)
        {
            LOG.warn("{} repair interval ({}s) is shorter than initial delay ({}s). Will use {}s as initial delay.",
                    repairConfigType, repairIntervalSeconds, initialDelaySeconds, repairIntervalSeconds);
            myInitialDelay = new Interval(myRepairInterval.getTime(), myRepairInterval.getUnit());
        }

        long errorIntervalSeconds = myAlarm.getErrorInterval().getInterval(TimeUnit.SECONDS);
        if (warningIntervalSeconds >= errorIntervalSeconds)
        {
            throw new IllegalArgumentException(String.format("""
                %s warning interval must be shorter than error interval.\
                 Current warning interval: %d seconds, error interval: %d seconds\
                """,
                    repairConfigType,
                    warningIntervalSeconds,
                    errorIntervalSeconds));
        }
    }

    /**
     * Returns the initial delay.
     * @return the initial delay
     */
    @JsonProperty("initial_delay")
    public final Interval getInitialDelay()
    {
        return myInitialDelay;
    }

    /**
     * Sets the initial delay.
     * @param initialDelay the initial delay
     */
    @JsonProperty("initial_delay")
    public final void setInitialDelay(final Interval initialDelay)
    {
        myInitialDelay = initialDelay;
    }

    /**
     * Convert this object to {@link RepairConfiguration}.
     * @return {@link RepairConfiguration}
     */
    public RepairConfiguration asRepairConfiguration()
    {
        RepairConfiguration.Builder builder = RepairConfiguration.newBuilder();
        if (myRandomDataCenters != null)
        {
            builder.withRandomDataCenters(myRandomDataCenters);
        }
        return builder
                .withRepairInterval(myRepairInterval.getInterval(TimeUnit.MILLISECONDS),
                        TimeUnit.MILLISECONDS)
                .withRepairWarningTime(myAlarm.getWarningInverval().getInterval(TimeUnit.MILLISECONDS),
                        TimeUnit.MILLISECONDS)
                .withRepairErrorTime(myAlarm.getErrorInterval().getInterval(TimeUnit.MILLISECONDS),
                        TimeUnit.MILLISECONDS)
                .withIgnoreTWCSTables(myIgnoreTwcsTables)
                .withRepairUnwindRatio(myUnwindRatio)
                .withTargetRepairSizeInBytes(mySizeTarget)
                .withBackoff(myBackoff.getInterval(TimeUnit.MILLISECONDS), TimeUnit.MILLISECONDS)
                .withRepairType(myRepairType)
                .withPriorityGranularityUnit(myPriority.getPriorityGranularityUnit())
                .withInitialDelay(myInitialDelay.getInterval(TimeUnit.MILLISECONDS), TimeUnit.MILLISECONDS)
                .withHistoryLookbackIntervals(getHistoryLookbackIntervals())
                .withDataCenters(myDataCenters)
                .build();
    }

    /**
     * The number of repair intervals of history to read back when priming repair state at cold start. Only the
     * global config carries this knob (it has no per-table override), so the base returns the default; see
     * {@code GlobalRepairConfig}. See issue #1952.
     *
     * @return the history lookback, in repair intervals.
     */
    public int getHistoryLookbackIntervals()
    {
        return DEFAULT_HISTORY_LOOKBACK_INTERVALS;
    }
}

