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
package com.alipay.sofa.jraft.util;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.alipay.sofa.jraft.util.timer.Timeout;
import com.alipay.sofa.jraft.util.timer.Timer;
import com.alipay.sofa.jraft.util.timer.TimerTask;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RepeatedTimerTest {
    private static class TestTimer extends RepeatedTimer {
        final AtomicInteger counter     = new AtomicInteger(0);
        final AtomicInteger destroyed   = new AtomicInteger(0);
        volatile int        nextTimeout = -1;

        public TestTimer(String name, int timeoutMs) {
            super(name, timeoutMs);
        }

        public TestTimer(String name, int timeoutMs, Timer timer) {
            super(name, timeoutMs, timer);
        }

        @Override
        protected int adjustTimeout(final int timeoutMs) {
            if (nextTimeout > 0) {
                return nextTimeout;
            } else {
                return timeoutMs;
            }
        }

        @Override
        protected void onDestroy() {
            destroyed.incrementAndGet();
        }

        @Override
        protected void onTrigger() {
            counter.incrementAndGet();
        }

    }

    private TestTimer timer;

    @Before
    public void setup() {
        this.timer = new TestTimer("test", 50);
    }

    @After
    public void teardown() {
        this.timer.destroy();
    }

    @Test
    public void testStartTrigger() throws Exception {
        assertEquals(0, this.timer.counter.get());
        this.timer.start();
        Thread.sleep(1000);
        assertEquals(20, this.timer.counter.get(), 3);
    }

    @Test
    public void testStopStart() throws Exception {
        // Drive the timer with a Timer that records every scheduled delay and runs a task only when the test fires
        // it, so the test checks the schedule itself instead of counting triggers in a fixed amount of wall-clock
        // time (which is too few on a busy machine).
        final ManualTimer manualTimer = new ManualTimer();
        final TestTimer timer = new TestTimer("test", 50, manualTimer);
        try {
            assertEquals(0, timer.counter.get());
            timer.start();
            fire(manualTimer, 20);
            assertEquals(20, timer.counter.get());

            final int scheduledBeforeStop = manualTimer.scheduledCount();
            timer.stop();
            // stop() cancels the pending trigger and schedules nothing new
            assertTrue(manualTimer.last().isCancelled());
            assertEquals(scheduledBeforeStop, manualTimer.scheduledCount());
            assertEquals(20, timer.counter.get());

            timer.start();
            assertEquals(scheduledBeforeStop + 1, manualTimer.scheduledCount());
            fire(manualTimer, 20);
            assertEquals(40, timer.counter.get());

            // every trigger, before and after the restart, is scheduled 50 ms after the previous one
            for (final ManualTimeout timeout : manualTimer.scheduled()) {
                assertEquals(50, timeout.delayMs);
            }
        } finally {
            timer.destroy();
        }
    }

    /** Fires the pending trigger {@code times} times; each run schedules the next one. */
    private static void fire(final ManualTimer timer, final int times) throws Exception {
        for (int i = 0; i < times; i++) {
            timer.last().fire();
        }
    }

    /** A {@link Timer} that records each scheduled task with its delay and runs it only when the test fires it. */
    private static class ManualTimer implements Timer {
        private final List<ManualTimeout> scheduled = new ArrayList<>();

        @Override
        public synchronized Timeout newTimeout(final TimerTask task, final long delay, final TimeUnit unit) {
            final ManualTimeout timeout = new ManualTimeout(this, task, unit.toMillis(delay));
            this.scheduled.add(timeout);
            return timeout;
        }

        @Override
        public Set<Timeout> stop() {
            return Collections.emptySet();
        }

        synchronized int scheduledCount() {
            return this.scheduled.size();
        }

        synchronized List<ManualTimeout> scheduled() {
            return new ArrayList<>(this.scheduled);
        }

        synchronized ManualTimeout last() {
            return this.scheduled.get(this.scheduled.size() - 1);
        }
    }

    private static class ManualTimeout implements Timeout {
        private final Timer      timer;
        private final TimerTask  task;
        final long               delayMs;
        private volatile boolean cancelled;
        private volatile boolean expired;

        ManualTimeout(final Timer timer, final TimerTask task, final long delayMs) {
            this.timer = timer;
            this.task = task;
            this.delayMs = delayMs;
        }

        void fire() throws Exception {
            assertFalse("fired a cancelled trigger", this.cancelled);
            this.expired = true;
            this.task.run(this);
        }

        @Override
        public Timer timer() {
            return this.timer;
        }

        @Override
        public TimerTask task() {
            return this.task;
        }

        @Override
        public boolean isExpired() {
            return this.expired;
        }

        @Override
        public boolean isCancelled() {
            return this.cancelled;
        }

        @Override
        public boolean cancel() {
            if (this.expired || this.cancelled) {
                return false;
            }
            this.cancelled = true;
            return true;
        }
    }

    @Test
    public void testRunOnce() throws Exception {
        assertEquals(0, this.timer.counter.get());
        this.timer.start();
        this.timer.runOnceNow();
        assertEquals(1, this.timer.counter.get());
        Thread.sleep(1000);
        assertEquals(20, this.timer.counter.get(), 3);
    }

    @Test
    public void testDestroy() throws Exception {
        this.timer.start();
        assertEquals(0, this.timer.destroyed.get());
        Thread.sleep(100);
        this.timer.destroy();
        assertEquals(1, this.timer.destroyed.get());
    }

    @Test
    public void testAdjustTimeout() throws Exception {
        this.timer.nextTimeout = 100;
        this.timer.start();
        Thread.sleep(1000);
        assertEquals(10, this.timer.counter.get(), 3);
    }

    @Test
    public void testReset() throws Exception {
        this.timer.start();
        assertEquals(50, this.timer.getTimeoutMs());
        for (int i = 0; i < 10; i++) {
            Thread.sleep(80);
            this.timer.reset();
        }
        assertEquals(10, this.timer.counter.get(), 3);
        this.timer.reset(100);
        for (int i = 0; i < 10; i++) {
            Thread.sleep(80);
            this.timer.reset();
        }
        assertEquals(10, this.timer.counter.get(), 3);
    }
}
