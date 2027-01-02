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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.Test;

import com.alipay.sofa.jraft.rhea.util.concurrent.DistributedLock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests when a {@link DefaultDistributedLock} starts and cancels the renewal of its lease. The replies of the
 * store are scripted and the renewals are run by hand, so the order of events is fixed.
 *
 * @author Tomohiro Iida
 */
public class DefaultDistributedLockTest {

    private final ScriptedStore          store    = new ScriptedStore();
    private final ManualWatchdog         watchdog = new ManualWatchdog();
    private final DefaultDistributedLock lock     = new DefaultDistributedLock(new byte[] { 1 }, 3, TimeUnit.SECONDS,
                                                      this.watchdog, this.store);

    @After
    public void tearDown() {
        this.watchdog.shutdownNow();
    }

    @Test
    public void secondUseOfSameLockObjectIsRenewed() {
        tryLock(1, 1);
        unlock(1, 0);
        assertTrue(renewal(0).isCancelled());

        tryLock(2, 1);
        assertRenewals(2);
        assertFalse(renewal(1).isCancelled());

        unlock(2, 0);
        assertTrue(renewal(1).isCancelled());
    }

    @Test
    public void lockingAgainAfterFailedRenewalIsRenewed() {
        tryLock(1, 1);
        runRenewal(0).complete(owner(0, 0, false));
        assertTrue(renewal(0).isCancelled());

        // the lease has expired: a new acquisition with a new token
        tryLock(2, 1);
        assertRenewals(2);
        runRenewal(1).completeExceptionally(new RuntimeException("expected by this test"));
        assertTrue(renewal(1).isCancelled());

        // the lease has not expired yet: a reentrant acquisition with the same token
        tryLock(2, 2);
        assertRenewals(3);
        assertFalse(renewal(2).isCancelled());
    }

    @Test
    public void lateFailedRenewalReplyDoesNotCancelNewRenewal() {
        tryLock(1, 1);
        final CompletableFuture<DistributedLock.Owner> reply1 = runRenewal(0);
        final CompletableFuture<DistributedLock.Owner> reply2 = runRenewal(0);
        unlock(1, 0);
        tryLock(2, 1);
        assertRenewals(2);

        reply1.complete(owner(0, 0, false));
        reply2.completeExceptionally(new RuntimeException("expected by this test"));
        assertFalse(renewal(1).isCancelled());
    }

    @Test
    public void lateFailedRenewalReplyDoesNotCancelNewRenewalOfSameToken() {
        tryLock(1, 1);
        final CompletableFuture<DistributedLock.Owner> reply1 = runRenewal(0);
        final CompletableFuture<DistributedLock.Owner> reply2 = runRenewal(0);
        reply1.completeExceptionally(new RuntimeException("expected by this test"));
        tryLock(1, 2);
        assertRenewals(2);

        reply2.completeExceptionally(new RuntimeException("expected by this test"));
        assertFalse(renewal(1).isCancelled());
    }

    @Test
    public void failedRenewalDoesNotWaitForMonitorOfLockObject() throws Exception {
        tryLock(1, 1);
        final CompletableFuture<DistributedLock.Owner> reply = runRenewal(0);
        final Thread applyThread = new Thread(() -> reply.complete(owner(0, 0, false)));
        synchronized (this.lock) {
            applyThread.start();
            applyThread.join(5000);
            assertFalse(applyThread.isAlive());
        }
        assertTrue(renewal(0).isCancelled());
    }

    @Test
    public void lateReplyFromOlderAcquisitionDoesNotStartRenewal() {
        tryLock(2, 1);
        tryLock(1, 1);
        assertRenewals(1);
        unlock(1, 0);
        assertFalse(renewal(0).isCancelled());

        runRenewal(0).complete(owner(0, 0, false));
        tryLock(1, 1);
        assertRenewals(1);
    }

    @Test
    public void reentrantLockKeepsOneRenewalUntilLastUnlock() {
        tryLock(1, 1);
        tryLock(1, 2);
        assertRenewals(1);

        unlock(1, 1);
        assertFalse(renewal(0).isCancelled());
        unlock(1, 0);
        assertTrue(renewal(0).isCancelled());
    }

    @Test
    public void failedUnlockCancelsOnlyRenewalOfItsOwnAcquisition() {
        tryLock(1, 1);
        failToUnlock(() -> { });
        assertTrue(renewal(0).isCancelled());

        tryLock(1, 2);
        assertRenewals(2);
        // the lock is acquired again before the release call fails
        failToUnlock(() -> tryLock(2, 1));
        assertRenewals(3);
        assertTrue(renewal(1).isCancelled());
        assertFalse(renewal(2).isCancelled());
    }

    private void tryLock(final long fencingToken, final long acquires) {
        this.store.lockReply = CompletableFuture.completedFuture(owner(fencingToken, acquires, true));
        assertTrue(this.lock.tryLock());
    }

    private void unlock(final long fencingToken, final long acquires) {
        this.store.releaseReply = () -> CompletableFuture.completedFuture(owner(fencingToken, acquires, true));
        this.lock.unlock();
    }

    private void failToUnlock(final Runnable beforeFailure) {
        this.store.releaseReply = () -> {
            beforeFailure.run();
            final CompletableFuture<DistributedLock.Owner> reply = new CompletableFuture<>();
            reply.completeExceptionally(new RuntimeException("expected by this test"));
            return reply;
        };
        try {
            this.lock.unlock();
        } catch (final Exception e) {
            return;
        }
        fail("unlock() should have failed");
    }

    private DistributedLock.Owner owner(final long fencingToken, final long acquires, final boolean success) {
        return DistributedLock.newOwnerBuilder() //
            .id(this.lock.getAcquirer().getId()) //
            .fencingToken(fencingToken) //
            .acquires(acquires) //
            .success(success) //
            .build();
    }

    private void assertRenewals(final int expected) {
        assertEquals(expected, this.watchdog.futures.size());
    }

    private ScheduledFuture<?> renewal(final int index) {
        return this.watchdog.futures.get(index);
    }

    /**
     * Sends one renewal request and returns its reply, which is still to be completed.
     */
    private CompletableFuture<DistributedLock.Owner> runRenewal(final int index) {
        this.store.renewalReply = new CompletableFuture<>();
        this.watchdog.commands.get(index).run();
        return this.store.renewalReply;
    }

    private static class ScriptedStore extends DefaultRheaKVStore {

        private CompletableFuture<DistributedLock.Owner>           lockReply;
        private CompletableFuture<DistributedLock.Owner>           renewalReply;
        private Supplier<CompletableFuture<DistributedLock.Owner>> releaseReply;

        @Override
        public CompletableFuture<DistributedLock.Owner> tryLockWith(final byte[] key, final boolean keepLease,
                                                                    final DistributedLock.Acquirer acquirer) {
            return keepLease ? this.renewalReply : this.lockReply;
        }

        @Override
        public CompletableFuture<DistributedLock.Owner> releaseLockWith(final byte[] key,
                                                                        final DistributedLock.Acquirer acquirer) {
            return this.releaseReply.get();
        }
    }

    /**
     * Records what is scheduled and never runs it by itself.
     */
    private static class ManualWatchdog extends ScheduledThreadPoolExecutor {

        private final List<Runnable>           commands = new ArrayList<>();
        private final List<ScheduledFuture<?>> futures  = new ArrayList<>();

        private ManualWatchdog() {
            super(1);
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(final Runnable command, final long initialDelay,
                                                      final long period, final TimeUnit unit) {
            final ScheduledFuture<?> future = super.scheduleAtFixedRate(command, 1, 1, TimeUnit.DAYS);
            this.commands.add(command);
            this.futures.add(future);
            return future;
        }
    }
}
