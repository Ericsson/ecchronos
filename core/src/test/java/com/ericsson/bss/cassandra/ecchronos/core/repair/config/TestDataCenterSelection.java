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
package com.ericsson.bss.cassandra.ecchronos.core.repair.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.Arrays;
import java.util.List;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.junit.Test;

public class TestDataCenterSelection
{
    @Test
    public void testNoneIsEmpty()
    {
        assertThat(DataCenterSelection.none().isEmpty()).isTrue();
        assertThat(DataCenterSelection.none().getDataCenters()).isEmpty();
        assertThat(DataCenterSelection.none().getRandomDataCenters()).isEmpty();
    }

    @Test
    public void testNothingGivenIsEmpty()
    {
        assertThat(DataCenterSelection.of(null, null)).isEqualTo(DataCenterSelection.none());
        assertThat(DataCenterSelection.of(List.of(), null)).isEqualTo(DataCenterSelection.none());
    }

    @Test
    public void testNamesAreSortedAndDeduplicated()
    {
        DataCenterSelection selection = DataCenterSelection.of(List.of("dc3", "dc1", "dc2", "dc1"), null);

        assertThat(selection.getDataCenters()).containsExactly("dc1", "dc2", "dc3");
        assertThat(selection.getRandomDataCenters()).isEmpty();
        assertThat(selection.isEmpty()).isFalse();
    }

    @Test
    public void testRandomDataCenters()
    {
        DataCenterSelection selection = DataCenterSelection.of(null, 2);

        assertThat(selection.getRandomDataCenters()).hasValue(2);
        assertThat(selection.getDataCenters()).isEmpty();
        assertThat(selection.isEmpty()).isFalse();
    }

    @Test
    public void testZeroRandomDataCentersIsNotEmpty()
    {
        DataCenterSelection selection = DataCenterSelection.of(List.of(), 0);

        assertThat(selection.getRandomDataCenters()).hasValue(0);
        assertThat(selection.isEmpty()).isFalse();
    }

    @Test
    public void testNamesAndRandomDataCentersAreRejected()
    {
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> DataCenterSelection.of(List.of("dc1"), 1));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> DataCenterSelection.of(List.of("dc1"), 0));
    }

    @Test
    public void testNegativeRandomDataCentersAreRejected()
    {
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> DataCenterSelection.of(null, -1));
    }

    @Test
    public void testBlankNamesAreRejected()
    {
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> DataCenterSelection.of(List.of("dc1", " "), null));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> DataCenterSelection.of(Arrays.asList("dc1", null), null));
    }

    @Test
    public void testEqualsAndHashCode()
    {
        EqualsVerifier.forClass(DataCenterSelection.class).verify();
    }
}
