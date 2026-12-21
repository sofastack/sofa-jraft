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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class RepeatedTimerTest {
    private static class TestTimer extends RepeatedTimer {
        final AtomicInteger counter     = new AtomicInteger(0);
        final AtomicInteger destroyed   = new AtomicInteger(0);
        volatile int        nextTimeout = -1;

        public TestTimer(String name, int timeoutMs) {
            super(name, timeoutMs);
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
        assertEquals(0, this.timer.counter.get());
        this.timer.start();
        // The timer fires every 50 ms. Wait for 20 triggers instead of counting the triggers in a fixed second:
        // on a busy machine the timer thread fires less often, and a fixed-time count is too low.
        awaitTriggers(20);
        this.timer.stop();
        // A trigger that was already running when stop() returned may still count once.
        final int stoppedAt = this.timer.counter.get();
        Thread.sleep(1000);
        assertTrue("timer fired while stopped: " + stoppedAt + " -> " + this.timer.counter.get(),
            this.timer.counter.get() <= stoppedAt + 1);
        final int restartedAt = this.timer.counter.get();
        this.timer.start();
        awaitTriggers(restartedAt + 20);
    }

    /**
     * Waits until the timer has fired {@code target} times, and checks that it did not fire faster than every 50 ms
     * (20 triggers take about one second; the old test allowed 25).
     */
    private void awaitTriggers(final int target) throws InterruptedException {
        final int from = this.timer.counter.get();
        final long start = System.nanoTime();
        final long deadline = start + TimeUnit.SECONDS.toNanos(30);
        while (this.timer.counter.get() < target && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue("timer fired " + this.timer.counter.get() + " times, expected " + target,
            this.timer.counter.get() >= target);
        assertTrue("timer fired " + (target - from) + " times in " + elapsedMs + " ms, faster than every 50 ms",
            elapsedMs >= (target - from - 5) * 50L);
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
