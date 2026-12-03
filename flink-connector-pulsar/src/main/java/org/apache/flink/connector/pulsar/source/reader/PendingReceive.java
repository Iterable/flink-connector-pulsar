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

import org.apache.flink.annotation.Internal;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Holds at most one outstanding {@code Consumer.receiveAsync()} future across fetches.
 *
 * <p>The Pulsar client dispatches a message to a pending receive future on its internal executor.
 * If the caller completes or cancels that future concurrently (for example on a fetch timeout), the
 * client can poll the future and then fail to complete it, or find the pending queue empty after
 * deciding not to enqueue the message, and it drops the message. So a timed-out wait leaves the
 * future pending and the next {@link #await} waits on the same future. The future is only released
 * by {@link #clear()} once the consumer is closed.
 */
@Internal
final class PendingReceive<T> {

    private final Supplier<CompletableFuture<T>> receiver;
    private CompletableFuture<T> pending;

    PendingReceive(Supplier<CompletableFuture<T>> receiver) {
        this.receiver = receiver;
    }

    /**
     * Waits up to {@code timeoutMs} for the next message. On {@link TimeoutException} the receive
     * stays outstanding for the next call.
     */
    T await(long timeoutMs) throws InterruptedException, ExecutionException, TimeoutException {
        if (pending == null) {
            pending = receiver.get();
        }
        try {
            T message = pending.get(timeoutMs, TimeUnit.MILLISECONDS);
            pending = null;
            return message;
        } catch (ExecutionException | CancellationException e) {
            pending = null;
            throw e;
        }
    }

    /**
     * Forgets the outstanding receive and returns its message if one already arrived, so the caller
     * can release it. Call only after the consumer is closed.
     */
    T clear() {
        CompletableFuture<T> future = pending;
        pending = null;
        if (future == null || !future.isDone() || future.isCompletedExceptionally()) {
            return null;
        }
        return future.join();
    }
}
