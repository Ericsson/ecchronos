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

import com.ericsson.bss.cassandra.ecchronos.application.spring.AbstractRepairConfigurationProvider;
import com.ericsson.bss.cassandra.ecchronos.core.repair.config.RepairConfiguration;
import com.ericsson.bss.cassandra.ecchronos.core.table.TableReference;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.ConfigurationException;
import java.util.Set;

import org.springframework.context.ApplicationContext;

import com.ericsson.bss.cassandra.ecchronos.application.config.ConfigurationHelper;

import com.ericsson.bss.cassandra.ecchronos.utils.annotations.VisibleForTesting;

/** File-based repair configuration provider that reads schedules from a YAML file. */
public class FileBasedRepairConfiguration extends AbstractRepairConfigurationProvider
{
    private static final String CONFIGURATION_FILE = "schedule.yml";

    private final RepairSchedule repairSchedule;

    /**
     * Constructs a new FileBasedRepairConfiguration using the default configuration file.
     *
     * @param applicationContext the Spring application context
     * @throws ConfigurationException if the configuration file cannot be read or parsed
     */
    public FileBasedRepairConfiguration(final ApplicationContext applicationContext) throws ConfigurationException
    {
        this(applicationContext, ConfigurationHelper.DEFAULT_INSTANCE, CONFIGURATION_FILE);
    }

    @VisibleForTesting
    FileBasedRepairConfiguration(final ApplicationContext applicationContext,
            final ConfigurationHelper configurationHelper,
            final String configurationFile) throws ConfigurationException
    {
        super(applicationContext);

        repairSchedule = configurationHelper.getConfiguration(configurationFile, RepairSchedule.class);
    }

    @Override
    public final Set<RepairConfiguration> forTable(final TableReference tableReference)
    {
        return repairSchedule.getRepairConfigurations(tableReference.getKeyspace(), tableReference.getTable());
    }

    /**
     * Returns whether any enabled per-table schedule in schedule.yml configures a non-default {@code size_target}.
     * See issue #1968.
     *
     * @return {@code true} if at least one enabled per-table schedule sets a size target.
     */
    public final boolean isAnySizeTargetConfigured()
    {
        return repairSchedule.isAnySizeTargetConfigured();
    }
}
