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
package com.alipay.sofa.jraft.rhea.client.failover.impl;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.rhea.client.failover.FailoverClosure;
import com.alipay.sofa.jraft.rhea.client.failover.RetryRunner;
import com.alipay.sofa.jraft.rhea.errors.Errors;
import com.alipay.sofa.jraft.rhea.errors.ErrorsHelper;
import com.alipay.sofa.jraft.rhea.storage.BaseKVStoreClosure;
import com.alipay.sofa.jraft.rhea.util.concurrent.NamedThreadFactory;

/**
 * A helper closure for failover, which is an immutable object.
 * A new object will be created when a retry operation occurs
 * and {@code retriesLeft} will decrease by 1, until
 * {@code retriesLeft} == 0.
 *
 * @author jiachun.fjc
 */
public final class FailoverClosureImpl<T> extends BaseKVStoreClosure implements FailoverClosure<T> {

    private static final Logger LOG                              = LoggerFactory.getLogger(FailoverClosureImpl.class);

    // How long to wait before retrying when the peer is not (or no longer) the leader. While a new leader is
    // being elected, the other peers may still name the old leader, so retrying at once can use up every
    // retry before the election finishes.
    static final long           LEADER_CHANGE_RETRY_DELAY_MILLIS = Long.getLong(
                                                                     "rhea.failover.leader_change_retry_delay_ms", 200);

    private static final class RetryScheduler {
        static final ScheduledExecutorService INSTANCE;
        static {
            final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(2, new NamedThreadFactory(
                "rheakv-failover-retry", true));
            executor.setRemoveOnCancelPolicy(true);
            INSTANCE = executor;
        }
    }

    private final CompletableFuture<T> future;
    private final boolean              retryOnInvalidEpoch;
    private final int                  retriesLeft;
    private final RetryRunner          retryRunner;

    public FailoverClosureImpl(CompletableFuture<T> future, int retriesLeft, RetryRunner retryRunner) {
        this(future, true, retriesLeft, retryRunner);
    }

    public FailoverClosureImpl(CompletableFuture<T> future, boolean retryOnInvalidEpoch, int retriesLeft,
                               RetryRunner retryRunner) {
        this.future = future;
        this.retryOnInvalidEpoch = retryOnInvalidEpoch;
        this.retriesLeft = retriesLeft;
        this.retryRunner = retryRunner;
    }

    @SuppressWarnings("unchecked")
    @Override
    public void run(final Status status) {
        if (status.isOk()) {
            success((T) getData());
            return;
        }

        final Errors error = getError();
        if (this.retriesLeft > 0
            && (ErrorsHelper.isInvalidPeer(error) || (this.retryOnInvalidEpoch && ErrorsHelper.isInvalidEpoch(error)))) {
            LOG.warn("[Failover] status: {}, error: {}, [{}] retries left.", status, error, this.retriesLeft);
            if (isLeaderChange(error) && LEADER_CHANGE_RETRY_DELAY_MILLIS > 0) {
                RetryScheduler.INSTANCE.schedule(() -> retry(status, error), LEADER_CHANGE_RETRY_DELAY_MILLIS,
                    TimeUnit.MILLISECONDS);
            } else {
                retry(status, error);
            }
        } else {
            if (this.retriesLeft <= 0) {
                LOG.error("[InvalidEpoch-Failover] status: {}, error: {}, {} retries left.", status, error,
                    this.retriesLeft);
            }
            failure(error);
        }
    }

    private static boolean isLeaderChange(final Errors error) {
        return error == Errors.NOT_LEADER || error == Errors.LEADER_NOT_AVAILABLE;
    }

    private void retry(final Status status, final Errors error) {
        try {
            this.retryRunner.run(error);
        } catch (final Throwable t) {
            // The retry failed before sending a request (for example, no leader was found in time). Nothing
            // would complete the future after that, so fail it now instead of leaving the caller waiting.
            LOG.error("[Failover] fail to retry, status: {}, error: {}.", status, error, t);
            failure(t);
        }
    }

    @Override
    public CompletableFuture<T> future() {
        return future;
    }

    @Override
    public void success(final T result) {
        this.future.complete(result);
    }

    @Override
    public void failure(final Throwable cause) {
        this.future.completeExceptionally(cause);
    }

    @Override
    public void failure(final Errors error) {
        if (error == null) {
            failure(new NullPointerException(
                "The error message is missing, this should not happen, now only the stack information can be referenced."));
        } else {
            failure(error.exception());
        }
    }
}
