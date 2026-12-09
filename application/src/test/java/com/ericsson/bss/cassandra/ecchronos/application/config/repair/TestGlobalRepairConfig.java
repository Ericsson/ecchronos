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
package com.ericsson.bss.cassandra.ecchronos.application.config.repair;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.repair.RepairType;

import java.util.concurrent.TimeUnit;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * Verifies the global-only history_lookback_intervals config and the initial_delay &lt; repair_interval startup
 * warning (issue #1952).
 */
public class TestGlobalRepairConfig
{
    private final ListAppender<ILoggingEvent> myLogAppender = new ListAppender<>();
    private final Logger myLogger = (Logger) LoggerFactory.getLogger(GlobalRepairConfig.class);

    @Before
    public void setUp()
    {
        myLogAppender.start();
        myLogger.addAppender(myLogAppender);
    }

    @After
    public void tearDown()
    {
        myLogger.detachAppender(myLogAppender);
        myLogAppender.stop();
    }

    @Test
    public void testDefaultHistoryLookbackIntervalsIsTwo()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        assertThat(config.getHistoryLookbackIntervals()).isEqualTo(2);
        assertThat(config.asRepairConfiguration().getHistoryLookbackIntervals()).isEqualTo(2);
    }

    @Test
    public void testHistoryLookbackIntervalsPropagatesToRepairConfiguration()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setHistoryLookbackIntervals(5);
        RepairConfiguration repairConfiguration = config.asRepairConfiguration();
        assertThat(repairConfiguration.getHistoryLookbackIntervals()).isEqualTo(5);
    }

    @Test
    public void testRepairTypeIsParsedFromYamlForEveryRepairType()
    {
        YAMLMapper mapper = new YAMLMapper();

        for (RepairType type : RepairType.values())
        {
            // Both lower case, as written in ecc.yml, and upper case must be accepted.
            for (String written : new String[] {type.name().toLowerCase(java.util.Locale.US), type.name()})
            {
                GlobalRepairConfig config = mapper.readValue("repair_type: " + written, GlobalRepairConfig.class);

                assertThat(config.getRepairType()).as("repair_type: %s", written).isEqualTo(type);
                assertThat(config.asRepairConfiguration().getRepairType()).isEqualTo(type);
            }
        }
    }

    @Test
    public void testPrimaryRangeRepairTypeIsAcceptedInTheConfigurationFile()
    {
        GlobalRepairConfig config = new YAMLMapper().readValue("repair_type: primary_range",
                GlobalRepairConfig.class);

        assertThat(config.getRepairType()).isEqualTo(RepairType.PRIMARY_RANGE);
    }

    @Test
    public void testAllReplicatedRangesRepairTypeIsAcceptedInTheConfigurationFile()
    {
        for (String value : new String[] {"all_replicated_ranges", "ALL_REPLICATED_RANGES"})
        {
            GlobalRepairConfig config = new YAMLMapper().readValue("repair_type: " + value,
                    GlobalRepairConfig.class);

            assertThat(config.getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
            assertThat(config.asRepairConfiguration().getRepairType()).isEqualTo(RepairType.ALL_REPLICATED_RANGES);
        }
    }

    @Test
    public void testWarnsWhenInitialDelayBelowRepairInterval()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setRepairInterval(new Interval(7, TimeUnit.DAYS));
        config.setInitialDelay(new Interval(1, TimeUnit.HOURS)); // < interval

        config.asRepairConfiguration();

        assertThat(myLogAppender.list)
                .anyMatch(e -> e.getFormattedMessage().contains("initial_delay")
                        && e.getFormattedMessage().contains("repair_interval"));
    }

    @Test
    public void testDoesNotWarnWhenInitialDelayAtLeastRepairInterval()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setRepairInterval(new Interval(1, TimeUnit.HOURS));
        config.setInitialDelay(new Interval(1, TimeUnit.DAYS)); // >= interval

        config.asRepairConfiguration();

        assertThat(myLogAppender.list)
                .noneMatch(e -> e.getFormattedMessage().contains("initial_delay")
                        && e.getFormattedMessage().contains("repair_interval"));
    }

    @Test
    public void testZeroRepairIntervalIsRejected()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setRepairInterval(new Interval(0, TimeUnit.DAYS));

        assertThatThrownBy(() -> config.validate("Global"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Global")
                .hasMessageContaining("repair interval")
                .hasMessageContaining("enabled: false");
    }

    @Test
    public void testNegativeRepairIntervalIsRejected()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setRepairInterval(new Interval(-1, TimeUnit.DAYS));

        assertThatThrownBy(() -> config.validate("Global"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("repair interval")
                .hasMessageContaining("enabled: false");
    }

    @Test
    public void testZeroRepairIntervalFromYamlIsRejected()
    {
        GlobalRepairConfig config = new YAMLMapper().readValue("interval:\n  time: 0\n  unit: days",
                GlobalRepairConfig.class);

        assertThatThrownBy(() -> config.validate("Global"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("enabled: false");
    }

    @Test
    public void testSmallestValidRepairIntervalIsAccepted()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setRepairInterval(new Interval(1, TimeUnit.SECONDS));

        assertThatCode(() -> config.validate("Global")).doesNotThrowAnyException();
        assertThat(config.asRepairConfiguration().getRepairIntervalInMs()).isEqualTo(1000L);
    }

    @Test
    public void testNoSizeTargetByDefault()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();

        assertThat(config.getSizeTarget()).isEqualTo(RepairConfiguration.FULL_REPAIR_SIZE);
        assertThat(config.isSizeTargetConfigured()).isFalse();
    }

    @Test
    public void testSizeTargetConfigured()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setSizeTarget("100m");

        assertThat(config.getSizeTarget()).isEqualTo(100L * 1024 * 1024);
        assertThat(config.isSizeTargetConfigured()).isTrue();
        assertThat(config.asRepairConfiguration().getTargetRepairSizeInBytes()).isEqualTo(100L * 1024 * 1024);
    }

    @Test
    public void testSizeTargetClearedIsNotConfigured()
    {
        GlobalRepairConfig config = new GlobalRepairConfig();
        config.setSizeTarget("100m");
        config.setSizeTarget(null);

        assertThat(config.isSizeTargetConfigured()).isFalse();
        assertThat(config.getSizeTarget()).isEqualTo(RepairConfiguration.FULL_REPAIR_SIZE);
    }
}
