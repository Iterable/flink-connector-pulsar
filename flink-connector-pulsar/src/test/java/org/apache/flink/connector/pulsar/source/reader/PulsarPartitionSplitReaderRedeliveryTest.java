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
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;

import static java.util.Collections.singletonList;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_ENABLE_SOURCE_METRICS;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_FETCH_ONE_MESSAGE_TIME;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_MAX_FETCH_TIME;
import static org.apache.flink.connector.pulsar.source.PulsarSourceOptions.PULSAR_SUBSCRIPTION_NAME;
import static org.apache.flink.metrics.groups.UnregisteredMetricsGroup.createSourceReaderMetricGroup;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Checks that {@link PulsarPartitionSplitReader} drops messages the broker redelivers after a
 * consumer reconnect. Runs against a mocked consumer, so it needs no Pulsar container.
 */
class PulsarPartitionSplitReaderRedeliveryTest {

    private final Queue<Message<byte[]>> queued = new ArrayDeque<>();
    private CompletableFuture<Message<byte[]>> waitingReceive;

    @Test
    void skipsMessagesRedeliveredAfterReconnect() throws Exception {
        PulsarPartitionSplitReader reader = splitReader(null);

        deliver(id(1), id(2), id(3));
        assertThat(fetch(reader)).containsExactly(id(1), id(2), id(3));

        // Nothing was acked, so after a reconnect the broker resends from the mark-delete position.
        List<Message<byte[]>> redelivered = deliver(id(1), id(2), id(3), id(4), id(5));
        assertThat(fetch(reader)).containsExactly(id(4), id(5));
        for (Message<byte[]> skipped : redelivered.subList(0, 3)) {
            verify(skipped).release();
        }
    }

    @Test
    void skipsRedeliveredMessagesInsideABatch() throws Exception {
        PulsarPartitionSplitReader reader = splitReader(null);

        deliver(batchId(1, 0), batchId(1, 1), batchId(1, 2));
        assertThat(fetch(reader)).containsExactly(batchId(1, 0), batchId(1, 1), batchId(1, 2));

        deliver(batchId(1, 0), batchId(1, 1), batchId(1, 2), batchId(1, 3), batchId(1, 4), id(2));
        assertThat(fetch(reader)).containsExactly(batchId(1, 3), batchId(1, 4), id(2));
    }

    @Test
    void skipsMessagesRedeliveredAfterReconnectOnARestoredSplit() throws Exception {
        PulsarPartitionSplitReader reader = splitReader(id(3));

        deliver(id(2), id(3), id(4), id(5));
        assertThat(fetch(reader)).containsExactly(id(4), id(5));

        deliver(id(4), id(5), id(6));
        assertThat(fetch(reader)).containsExactly(id(6));
    }

    private static MessageId id(long entryId) {
        return new MessageIdImpl(1, entryId, 0);
    }

    private static MessageId batchId(long entryId, int batchIndex) {
        return new BatchMessageIdImpl(1, entryId, 0, batchIndex);
    }

    /** Hands the messages to a receive that is already waiting, then queues the rest. */
    private List<Message<byte[]>> deliver(MessageId... ids) {
        List<Message<byte[]>> messages = new ArrayList<>();
        for (MessageId id : ids) {
            @SuppressWarnings("unchecked")
            Message<byte[]> message = mock(Message.class);
            when(message.getMessageId()).thenReturn(id);
            messages.add(message);
            if (waitingReceive != null && !waitingReceive.isDone()) {
                waitingReceive.complete(message);
                waitingReceive = null;
            } else {
                queued.add(message);
            }
        }
        return messages;
    }

    private CompletableFuture<Message<byte[]>> receiveAsync() {
        Message<byte[]> next = queued.poll();
        if (next != null) {
            return CompletableFuture.completedFuture(next);
        }
        waitingReceive = new CompletableFuture<>();
        return waitingReceive;
    }

    private static List<MessageId> fetch(PulsarPartitionSplitReader reader) throws Exception {
        List<MessageId> ids = new ArrayList<>();
        RecordsWithSplitIds<Message<byte[]>> records = reader.fetch();
        if (records.nextSplit() != null) {
            Message<byte[]> record;
            while ((record = records.nextRecordFromSplit()) != null) {
                ids.add(record.getMessageId());
            }
        }
        return ids;
    }

    @SuppressWarnings("unchecked")
    private PulsarPartitionSplitReader splitReader(MessageId latestConsumedId) throws Exception {
        Consumer<byte[]> consumer = mock(Consumer.class);
        when(consumer.receiveAsync()).thenAnswer(invocation -> receiveAsync());

        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.subscribeAsync(any(), any(), any()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(consumer));
        // The restore path resets the subscription cursor through a temporary consumer.
        ConsumerBuilder<Object> cursorConsumerBuilder = mock(ConsumerBuilder.class, RETURNS_SELF);
        when(cursorConsumerBuilder.subscribe()).thenReturn(mock(Consumer.class));
        when(client.newConsumer(any(Schema.class))).thenReturn(cursorConsumerBuilder);

        Configuration config = new Configuration();
        config.set(PULSAR_SUBSCRIPTION_NAME, "redelivery-test");
        config.set(PULSAR_ENABLE_SOURCE_METRICS, false);
        config.set(PULSAR_FETCH_ONE_MESSAGE_TIME, Duration.ofMillis(50));
        config.set(PULSAR_MAX_FETCH_TIME, Duration.ofMillis(500));

        PulsarPartitionSplitReader reader =
                new PulsarPartitionSplitReader(
                        client,
                        new SourceConfiguration(config),
                        Schema.BYTES,
                        PulsarCrypto.disabled(),
                        createSourceReaderMetricGroup());
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("redelivery-test", 0),
                        StopCursor.never(),
                        latestConsumedId,
                        null);
        reader.handleSplitsChanges(new SplitsAddition<>(singletonList(split)));
        return reader;
    }
}
