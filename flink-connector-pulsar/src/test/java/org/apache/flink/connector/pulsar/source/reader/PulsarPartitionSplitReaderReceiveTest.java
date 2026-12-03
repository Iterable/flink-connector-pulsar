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

package org.apache.flink.connector.pulsar.source.reader;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.pulsar.common.crypto.PulsarCrypto;
import org.apache.flink.connector.pulsar.source.config.SourceConfiguration;
import org.apache.flink.connector.pulsar.source.enumerator.cursor.StopCursor;
import org.apache.flink.connector.pulsar.source.enumerator.topic.TopicPartition;
import org.apache.flink.connector.pulsar.source.split.PulsarPartitionSplit;

import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static java.util.Collections.singletonList;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_ADMIN_URL;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_SERVICE_URL;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_ENABLE_SOURCE_METRICS;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_FETCH_ONE_MESSAGE_TIME;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_MAX_FETCH_RECORDS;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_MAX_FETCH_TIME;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_SUBSCRIPTION_NAME;
import static org.apache.flink.metrics.groups.UnregisteredMetricsGroup.createSourceReaderMetricGroup;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for how {@link PulsarPartitionSplitReader} keeps a receive across fetches. */
class PulsarPartitionSplitReaderReceiveTest {

    private final CompletableFuture<Message<byte[]>> first = new CompletableFuture<>();
    private final CompletableFuture<Message<byte[]>> second = new CompletableFuture<>();

    private Consumer<byte[]> consumer;
    private PulsarPartitionSplitReader reader;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        consumer = mock(Consumer.class);
        when(consumer.receiveAsync()).thenReturn(first, second);

        PulsarClientImpl client = mock(PulsarClientImpl.class);
        doReturn(completedFuture(consumer)).when(client).subscribeAsync(any(), any(), any());

        Configuration config = new Configuration();
        config.set(PULSAR_SERVICE_URL, "pulsar://localhost:6650");
        config.set(PULSAR_ADMIN_URL, "http://localhost:8080");
        config.set(PULSAR_SUBSCRIPTION_NAME, "sub");
        config.set(PULSAR_ENABLE_SOURCE_METRICS, false);
        config.set(PULSAR_MAX_FETCH_RECORDS, 10);
        config.set(PULSAR_FETCH_ONE_MESSAGE_TIME, Duration.ofMillis(20));
        config.set(PULSAR_MAX_FETCH_TIME, Duration.ofMillis(100));

        reader =
                new PulsarPartitionSplitReader(
                        client,
                        new SourceConfiguration(config),
                        Schema.BYTES,
                        PulsarCrypto.disabled(),
                        createSourceReaderMetricGroup());
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/topic", 0),
                        StopCursor.never(),
                        null,
                        null);
        reader.handleSplitsChanges(new SplitsAddition<>(singletonList(split)));
    }

    @Test
    void messageArrivingAfterTimeoutIsReturnedByNextFetch() throws Exception {
        assertThat(messages(reader.fetch())).isEmpty();
        assertThat(first).isNotDone();

        Message<byte[]> message = message(1);
        first.complete(message);

        assertThat(messages(reader.fetch())).containsExactly(message);
        verify(consumer, times(2)).receiveAsync();
        assertThat(second).isNotDone();
    }

    @Test
    void closeReleasesMessageThatArrivedAfterLastFetch() throws Exception {
        reader.fetch();
        Message<byte[]> message = message(1);
        first.complete(message);

        reader.close();

        verify(consumer).close();
        verify(message).release();
    }

    @Test
    void closeReleasesMessageEvenIfConsumerCloseFails() throws Exception {
        reader.fetch();
        Message<byte[]> message = message(1);
        first.complete(message);
        doThrow(new PulsarClientException("boom")).when(consumer).close();

        assertThatThrownBy(reader::close).isInstanceOf(PulsarClientException.class);

        verify(message).release();
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message(long entryId) {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(1, entryId, 0));
        return message;
    }

    private static List<Message<byte[]>> messages(RecordsWithSplitIds<Message<byte[]>> records) {
        List<Message<byte[]>> messages = new ArrayList<>();
        while (records.nextSplit() != null) {
            Message<byte[]> message;
            while ((message = records.nextRecordFromSplit()) != null) {
                messages.add(message);
            }
        }
        return messages;
    }
}
