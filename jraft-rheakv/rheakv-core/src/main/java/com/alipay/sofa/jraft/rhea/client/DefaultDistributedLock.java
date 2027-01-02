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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.alipay.sofa.jraft.rhea.errors.InvalidLockAcquirerException;
import com.alipay.sofa.jraft.rhea.util.StackTraceUtil;
import com.alipay.sofa.jraft.util.internal.ThrowUtil;
import com.alipay.sofa.jraft.rhea.util.concurrent.DistributedLock;

/**
 * Default implementation with distributed lock.
 *
 * @author jiachun.fjc
 */
class DefaultDistributedLock extends DistributedLock<byte[]> {

    private static final Logger      LOG            = LoggerFactory.getLogger(DefaultDistributedLock.class);

    private final DefaultRheaKVStore rheaKVStore;

    // Renewal callbacks can run on the raft apply thread, so they must not wait for a monitor that user code
    // can hold, i.e. that of this lock object.
    private final Object             renewalMonitor = new Object();
    // The latest lease renewal, guarded by renewalMonitor. It is kept after it has been cancelled, so that a
    // late reply from an older acquisition can't start a new one.
    private LeaseRenewal             leaseRenewal;

    protected DefaultDistributedLock(byte[] target, long lease, TimeUnit unit, ScheduledExecutorService watchdog,
                                     DefaultRheaKVStore rheaKVStore) {
        super(target, lease, unit, watchdog);
        this.rheaKVStore = rheaKVStore;
    }

    @Override
    public void unlock() {
        final byte[] internalKey = getInternalKey();
        final Acquirer acquirer = getAcquirer();
        // if the release fails there is no reply to take the token from
        final long fencingToken = acquirer.getFencingToken();
        try {
            final Owner owner = this.rheaKVStore.releaseLockWith(internalKey, acquirer).get();
            updateOwner(owner);
            if (!owner.isSameAcquirer(acquirer)) {
                final String message = String.format(
                    "an invalid acquirer [%s] trying to unlock, the real owner is [%s]", acquirer, owner);
                throw new InvalidLockAcquirerException(message);
            }
            if (owner.getAcquires() <= 0) {
                tryCancelScheduling(owner.getFencingToken());
            }
        } catch (final InvalidLockAcquirerException e) {
            LOG.error("Fail to unlock, {}.", StackTraceUtil.stackTrace(e));
            ThrowUtil.throwException(e);
        } catch (final Throwable t) {
            LOG.error("Fail to unlock: {}, will cancel scheduling, {}.", acquirer, StackTraceUtil.stackTrace(t));
            tryCancelScheduling(fencingToken);
            ThrowUtil.throwException(t);
        }
    }

    @Override
    protected Owner internalTryLock(final byte[] ctx) {
        final byte[] internalKey = getInternalKey();
        final Acquirer acquirer = getAcquirer();
        acquirer.setContext(ctx);
        final CompletableFuture<Owner> future = this.rheaKVStore.tryLockWith(internalKey, false, acquirer);
        final Owner owner = FutureHelper.get(future);
        if (!owner.isSuccess()) {
            updateOwner(owner);
            return owner;
        }

        // if success, update the fencing token in acquirer
        updateOwnerAndAcquirer(owner);

        final ScheduledExecutorService watchdog = getWatchdog();
        if (watchdog == null) {
            return owner;
        }
        // schedule keeping lease
        final long period = (acquirer.getLeaseMillis() / 3) << 1;
        tryScheduleKeepingLease(watchdog, internalKey, acquirer, owner.getFencingToken(), period);
        return owner;
    }

    private void tryScheduleKeepingLease(final ScheduledExecutorService watchdog, final byte[] key,
                                         final Acquirer acquirer, final long fencingToken, final long period) {
        synchronized (this.renewalMonitor) {
            final LeaseRenewal current = this.leaseRenewal;
            if (current != null) {
                if (fencingToken < current.fencingToken) {
                    // a late reply from an older acquisition
                    return;
                }
                if (fencingToken == current.fencingToken && !current.cancelled) {
                    // reentrant, the lease is already being kept
                    return;
                }
                tryCancelScheduling(current);
            }
            final LeaseRenewal renewal = new LeaseRenewal(fencingToken);
            renewal.future = scheduleKeepingLease(watchdog, key, acquirer, renewal, period);
            this.leaseRenewal = renewal;
        }
    }

    private ScheduledFuture<?> scheduleKeepingLease(final ScheduledExecutorService watchdog, final byte[] key,
                                                    final Acquirer acquirer, final LeaseRenewal renewal,
                                                    final long period) {
        return watchdog.scheduleAtFixedRate(() -> {
            try {
                if (renewal.cancelled) {
                    // last time fail to cancel
                    tryCancelScheduling(renewal);
                    return;
                }
                this.rheaKVStore.tryLockWith(key, true, acquirer).whenComplete((result, throwable) -> {
                    if (throwable != null) {
                        LOG.error("Fail to keeping lease with lock: {}, {}.", acquirer, StackTraceUtil.stackTrace(throwable));
                        tryCancelScheduling(renewal);
                        return;
                    }
                    if (!result.isSuccess()) {
                        LOG.warn("Fail to keeping lease with lock: {}, and result detail is: {}.", acquirer, result);
                        tryCancelScheduling(renewal);
                        return;
                    }
                    LOG.debug("Keeping lease with lock: {}.", acquirer);
                });
            } catch (final Throwable t) {
                LOG.error("Fail to keeping lease with lock: {}, {}.", acquirer, StackTraceUtil.stackTrace(t));
                tryCancelScheduling(renewal);
            }
        }, period, period, TimeUnit.MILLISECONDS);
    }

    private void tryCancelScheduling(final long fencingToken) {
        synchronized (this.renewalMonitor) {
            final LeaseRenewal current = this.leaseRenewal;
            if (current != null && current.fencingToken == fencingToken) {
                tryCancelScheduling(current);
            }
        }
    }

    private void tryCancelScheduling(final LeaseRenewal renewal) {
        synchronized (this.renewalMonitor) {
            renewal.cancelled = true;
            renewal.future.cancel(true);
        }
    }

    /**
     * The scheduled lease renewal of one acquisition.
     */
    private static final class LeaseRenewal {

        private final long         fencingToken;
        // assigned under renewalMonitor, before anyone can cancel this renewal
        private ScheduledFuture<?> future;
        private volatile boolean   cancelled;

        private LeaseRenewal(final long fencingToken) {
            this.fencingToken = fencingToken;
        }
    }
}
