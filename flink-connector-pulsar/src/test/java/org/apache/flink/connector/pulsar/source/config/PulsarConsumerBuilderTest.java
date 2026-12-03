/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.pulsar.source.config;

import org.apache.flink.configuration.Configuration;

import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.concurrent.CompletableFuture;

import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_SERVICE_URL;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_RECEIVER_QUEUE_SIZE;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_SUBSCRIPTION_NAME;
import static org.apache.flink.connector.pulsar.source.config.PulsarSourceConfigUtils.createConsumerBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link PulsarConsumerBuilder}. */
class PulsarConsumerBuilderTest {

    @Test
    void zeroReceiverQueueSizeIsRaisedToOne() {
        assertThat(subscribedReceiverQueueSize(0)).isEqualTo(1);
    }

    @Test
    void positiveReceiverQueueSizeIsKept() {
        assertThat(subscribedReceiverQueueSize(1)).isEqualTo(1);
        assertThat(subscribedReceiverQueueSize(2000)).isEqualTo(2000);
    }

    @SuppressWarnings("unchecked")
    private static int subscribedReceiverQueueSize(int receiverQueueSize) {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.subscribeAsync(any(ConsumerConfigurationData.class), any(), any()))
                .thenReturn(new CompletableFuture<>());

        Configuration config = new Configuration();
        config.set(PULSAR_SERVICE_URL, "pulsar://localhost:6650");
        config.set(PULSAR_SUBSCRIPTION_NAME, "sub");
        config.set(PULSAR_RECEIVER_QUEUE_SIZE, receiverQueueSize);

        createConsumerBuilder(client, Schema.BYTES, new SourceConfiguration(config))
                .topic("persistent://public/default/topic-partition-0")
                .subscribeAsync();

        ArgumentCaptor<ConsumerConfigurationData<byte[]>> conf =
                ArgumentCaptor.forClass(ConsumerConfigurationData.class);
        verify(client).subscribeAsync(conf.capture(), eq(Schema.BYTES), any());
        return conf.getValue().getReceiverQueueSize();
    }
}
