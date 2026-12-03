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

import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PendingReceiveTest {

    /**
     * Mirrors how {@code ConsumerImpl} hands a message to a pending {@code receiveAsync()} future:
     * the internal executor polls the future (skipping done ones), then completes it in a later
     * task. A future the caller completed in between makes that completion fail, and the client
     * drops the message.
     */
    private static final class FakeConsumer {
        private final ConcurrentLinkedQueue<CompletableFuture<String>> pendingReceives =
                new ConcurrentLinkedQueue<>();
        private final AtomicInteger receiveCalls = new AtomicInteger();
        private int dropped;

        CompletableFuture<String> receiveAsync() {
            receiveCalls.incrementAndGet();
            CompletableFutureCancellationHandler handler =
                    new CompletableFutureCancellationHandler();
            CompletableFuture<String> future = handler.createFuture();
            pendingReceives.add(future);
            handler.setCancelAction(() -> pendingReceives.remove(future));
            return future;
        }

        CompletableFuture<String> pollPendingReceive() {
            CompletableFuture<String> future;
            do {
                future = pendingReceives.poll();
            } while (future != null && future.isDone());
            return future;
        }

        void completePendingReceive(CompletableFuture<String> future, String message) {
            if (!future.complete(message)) {
                dropped++;
            }
        }
    }

    @Test
    void messageDispatchedDuringTimeoutIsReturnedByNextAwait() throws Exception {
        FakeConsumer consumer = new FakeConsumer();
        PendingReceive<String> receive = new PendingReceive<>(consumer::receiveAsync);

        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);
        CompletableFuture<String> polled = consumer.pollPendingReceive();
        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);
        consumer.completePendingReceive(polled, "m1");

        assertThat(receive.await(1)).isEqualTo("m1");
        assertThat(consumer.dropped).isZero();
        assertThat(consumer.receiveCalls).hasValue(1);
    }

    @Test
    void completingOrCancellingTheReceiveOnTimeoutDropsTheMessage() {
        FakeConsumer consumer = new FakeConsumer();

        CompletableFuture<String> timedOut = consumer.receiveAsync();
        CompletableFuture<String> polled = consumer.pollPendingReceive();
        timedOut.completeExceptionally(new TimeoutException());
        consumer.completePendingReceive(polled, "m1");

        CompletableFuture<String> cancelled = consumer.receiveAsync();
        CompletableFuture<String> polledAgain = consumer.pollPendingReceive();
        cancelled.cancel(false);
        consumer.completePendingReceive(polledAgain, "m2");

        assertThat(consumer.dropped).isEqualTo(2);
    }

    @Test
    void timeoutKeepsTheReceiveOutstanding() {
        FakeConsumer consumer = new FakeConsumer();
        PendingReceive<String> receive = new PendingReceive<>(consumer::receiveAsync);

        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);
        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);

        assertThat(consumer.receiveCalls).hasValue(1);
        assertThat(consumer.pendingReceives).hasSize(1);
        assertThat(consumer.pendingReceives.peek()).isNotDone();
    }

    @Test
    void failedReceiveIsReplacedOnNextAwait() throws Exception {
        CompletableFuture<String> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("boom"));
        CompletableFuture<String> next = CompletableFuture.completedFuture("m1");
        AtomicInteger calls = new AtomicInteger();
        PendingReceive<String> receive =
                new PendingReceive<>(() -> calls.getAndIncrement() == 0 ? failed : next);

        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(ExecutionException.class);
        assertThat(receive.await(1)).isEqualTo("m1");
    }

    @Test
    void clearStartsANewReceive() {
        FakeConsumer consumer = new FakeConsumer();
        PendingReceive<String> receive = new PendingReceive<>(consumer::receiveAsync);

        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);
        assertThat(receive.clear()).isNull();
        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);

        assertThat(consumer.receiveCalls).hasValue(2);
    }

    @Test
    void clearReturnsMessageThatArrivedAfterTimeout() {
        CompletableFuture<String> future = new CompletableFuture<>();
        PendingReceive<String> receive = new PendingReceive<>(() -> future);

        assertThatThrownBy(() -> receive.await(1)).isInstanceOf(TimeoutException.class);
        future.complete("m1");

        assertThat(receive.clear()).isEqualTo("m1");
    }
}
