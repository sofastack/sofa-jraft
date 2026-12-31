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
package com.alipay.sofa.jraft.rhea.util.concurrent;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * {@link DistributedLock#tryLock(long, TimeUnit)} when a reply arrives after the waiting time.
 */
public class DistributedLockTryLockTest {

    /** A lock whose replies are scripted: each attempt takes {@code delayMillis} and returns the next owner. */
    private static final class ScriptedLock extends DistributedLock<byte[]> {
        private final Deque<DistributedLock.Owner> replies = new ArrayDeque<>();
        private final long                         delayMillis;
        private int                                attempts;

        ScriptedLock(final long delayMillis) {
            super(new byte[] { 1 }, 3, TimeUnit.SECONDS, null);
            this.delayMillis = delayMillis;
        }

        ScriptedLock reply(final boolean success, final long remainingMillis) {
            this.replies.add(DistributedLock.newOwnerBuilder().id(success ? getAcquirer().getId() : "other")
                .remainingMillis(remainingMillis).success(success).build());
            return this;
        }

        @Override
        public void unlock() {
        }

        @Override
        protected DistributedLock.Owner internalTryLock(final byte[] ctx) {
            this.attempts++;
            try {
                Thread.sleep(this.delayMillis);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return this.replies.poll();
        }
    }

    @Test
    public void lockFreedWithinWaitingTimeIsAcquiredEvenIfTheReplyIsLate() {
        // the first reply arrives after the 100 ms waiting time, but says the owner's lease ends 10 ms after the
        // request was sent, so the lock was free within the waiting time
        final ScriptedLock lock = new ScriptedLock(300).reply(false, 10).reply(true,
            DistributedLock.OwnerBuilder.NEW_ACQUIRE_SUCCESS);
        assertTrue(lock.tryLock(100, TimeUnit.MILLISECONDS));
        assertEquals(2, lock.attempts);
    }

    @Test
    public void lockNotFreedWithinWaitingTimeIsNotAcquired() {
        // the owner's lease ends after the waiting time
        final ScriptedLock lock = new ScriptedLock(300).reply(false, 1000).reply(true,
            DistributedLock.OwnerBuilder.NEW_ACQUIRE_SUCCESS);
        assertFalse(lock.tryLock(100, TimeUnit.MILLISECONDS));
        assertEquals(1, lock.attempts);
    }

    @Test
    public void noAttemptIsSentAfterTheWaitingTime() {
        // the lease should have ended within the waiting time, but the retry, sent after it, still fails
        final ScriptedLock lock = new ScriptedLock(300).reply(false, 10).reply(false, 10)
            .reply(true, DistributedLock.OwnerBuilder.NEW_ACQUIRE_SUCCESS);
        assertFalse(lock.tryLock(100, TimeUnit.MILLISECONDS));
        assertEquals(2, lock.attempts);
    }
}
