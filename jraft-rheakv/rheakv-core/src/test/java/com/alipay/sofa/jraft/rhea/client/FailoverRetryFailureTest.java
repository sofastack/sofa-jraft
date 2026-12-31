/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alipay.sofa.jraft.rhea.client;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Assert;
import org.junit.Test;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.rhea.client.failover.FailoverClosure;
import com.alipay.sofa.jraft.rhea.client.failover.impl.BoolFailoverFuture;
import com.alipay.sofa.jraft.rhea.client.failover.impl.FailoverClosureImpl;
import com.alipay.sofa.jraft.rhea.client.failover.impl.ListFailoverFuture;
import com.alipay.sofa.jraft.rhea.client.failover.impl.MapFailoverFuture;
import com.alipay.sofa.jraft.rhea.errors.Errors;
import com.alipay.sofa.jraft.rhea.errors.RouteTableException;

/**
 * A retry can fail before it sends a request, for example when no leader is found in time. The future must then
 * fail, because nothing else will complete it.
 */
public class FailoverRetryFailureTest {

    private static final RouteTableException NO_LEADER = new RouteTableException("no leader in group: test");

    @Test
    public void failoverClosureFailsWhenRetryThrows() throws Exception {
        final CompletableFuture<Boolean> future = new CompletableFuture<>();
        final FailoverClosure<Boolean> closure = new FailoverClosureImpl<>(future, 3, retryCause -> {
            throw NO_LEADER;
        });
        closure.setError(Errors.NOT_LEADER);
        closure.run(new Status(-1, "not leader"));
        assertFailsWith(future, NO_LEADER);
    }

    @Test
    public void failoverClosureWaitsBeforeRetryingOnLeaderChange() throws Exception {
        final long start = System.nanoTime();
        final AtomicLong retriedAfterNanos = new AtomicLong(-1);
        final CompletableFuture<Boolean> future = new CompletableFuture<>();
        final FailoverClosure<Boolean> closure = new FailoverClosureImpl<>(future, 3, retryCause -> {
            retriedAfterNanos.set(System.nanoTime() - start);
            future.complete(true);
        });
        closure.setError(Errors.NOT_LEADER);
        closure.run(new Status(-1, "not leader"));
        Assert.assertTrue(future.get(5, TimeUnit.SECONDS));
        Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(retriedAfterNanos.get()) >= 100);
    }

    @Test
    public void boolFailoverFutureFailsWhenRetryThrows() throws Exception {
        final BoolFailoverFuture future = new BoolFailoverFuture(3, retryCause -> {
            throw NO_LEADER;
        });
        future.completeExceptionally(Errors.INVALID_REGION_MEMBERSHIP.exception());
        assertFailsWith(future, NO_LEADER);
    }

    @Test
    public void listFailoverFutureFailsWhenRetryThrows() throws Exception {
        final ListFailoverFuture<Integer> future = new ListFailoverFuture<>(3, retryCause -> {
            throw NO_LEADER;
        });
        future.completeExceptionally(Errors.INVALID_REGION_MEMBERSHIP.exception());
        assertFailsWith(future, NO_LEADER);
    }

    @Test
    public void mapFailoverFutureFailsWhenRetryThrows() throws Exception {
        final MapFailoverFuture<String, Integer> future = new MapFailoverFuture<>(3, retryCause -> {
            throw NO_LEADER;
        });
        future.completeExceptionally(Errors.INVALID_REGION_MEMBERSHIP.exception());
        assertFailsWith(future, NO_LEADER);
    }

    private static void assertFailsWith(final CompletableFuture<?> future, final Throwable expected) throws Exception {
        try {
            future.get(5, TimeUnit.SECONDS);
            Assert.fail("the future should have failed");
        } catch (final ExecutionException e) {
            Assert.assertSame(expected, e.getCause());
        }
    }
}
