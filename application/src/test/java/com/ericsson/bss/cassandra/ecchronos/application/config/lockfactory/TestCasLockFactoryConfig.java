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
package com.ericsson.bss.cassandra.ecchronos.application.config.lockfactory;

import com.ericsson.bss.cassandra.ecchronos.application.config.Config;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLMapper;

import org.junit.Test;

import java.io.File;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestCasLockFactoryConfig
{
    @Test
    public void testCasLockFactoryConfigWithProvidedValue() throws IOException
    {
        CasLockFactoryConfig casLockFactoryConfig = getCasLockFactoryConfig("all_set.yml");
        assertThat(casLockFactoryConfig.getKeyspaceName()).isEqualTo("ecc");
        assertThat(casLockFactoryConfig.getFailureCacheExpiryTimeInSeconds()).isEqualTo(100L);
        assertThat(casLockFactoryConfig.getLocksPerResource()).isEqualTo(3);
        assertThat(casLockFactoryConfig.getSingleSessionLocksPerDataCenter()).isEqualTo(2);
    }

    @Test
    public void testCasLockFactoryConfigDefaultValue() throws IOException
    {
        CasLockFactoryConfig casLockFactoryConfig = getCasLockFactoryConfig("nothing_set.yml");
        assertThat(casLockFactoryConfig.getKeyspaceName()).isEqualTo("ecchronos");
        assertThat(casLockFactoryConfig.getFailureCacheExpiryTimeInSeconds()).isEqualTo(30L);
        assertThat(casLockFactoryConfig.getLocksPerResource()).isEqualTo(3);
        assertThat(casLockFactoryConfig.getSingleSessionLocksPerDataCenter()).isEqualTo(1);
    }

    @Test
    public void testSingleSessionLocksPerDataCenterMustBeAtLeastOne()
    {
        CasLockFactoryConfig casLockFactoryConfig = new CasLockFactoryConfig();

        casLockFactoryConfig.setSingleSessionLocksPerDataCenter(1);
        assertThat(casLockFactoryConfig.getSingleSessionLocksPerDataCenter()).isEqualTo(1);
        assertThatThrownBy(() -> casLockFactoryConfig.setSingleSessionLocksPerDataCenter(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("single_session_locks_per_datacenter must be at least 1");
        assertThat(casLockFactoryConfig.getSingleSessionLocksPerDataCenter()).isEqualTo(1);
    }

    private CasLockFactoryConfig getCasLockFactoryConfig(final String fileName) throws IOException
    {
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        File file = new File(classLoader.getResource(fileName).getFile());
        ObjectMapper mapper = new YAMLMapper();
        Config config = mapper.readValue(file, Config.class);
        return config.getLockFactory().getCasLockFactoryConfig();
    }
}
