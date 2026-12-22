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

import java.util.concurrent.FutureTask;

import org.junit.Assert;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

/**
 *
 * @author jiachun.fjc
 */
public class ByteBufferCollectorTest {

    @Test
    public void testSmallSizeRecycle() {
        final ByteBufferCollector object = ByteBufferCollector.allocateByRecyclers(4096);
        object.recycle();
        assertEquals(4096, ByteBufferCollector.allocateByRecyclers().capacity());
    }

    @Test
    public void testLargeSizeRecycle() {
        final ByteBufferCollector object = ByteBufferCollector.allocateByRecyclers(4 * 1024 * 1024 + 1);
        object.recycle();
        assertEquals(Utils.RAFT_DATA_BUF_SIZE, ByteBufferCollector.allocateByRecyclers().capacity());
    }

    @Test(expected = IllegalStateException.class)
    public void testMultipleRecycle() {
        final ByteBufferCollector object = ByteBufferCollector.allocateByRecyclers();
        object.recycle();
        object.recycle();
    }

    @Test
    public void testMultipleRecycleAtDifferentThread() throws Exception {
        // The recycler keeps one object stack per thread. Use a fresh owner thread so that the stack starts empty;
        // the stack of the test runner thread keeps state from earlier tests and runs, and then the object recycled
        // by the other thread is not always the next one handed out
        final FutureTask<Void> task = new FutureTask<>(() -> {
            final ByteBufferCollector object = ByteBufferCollector.allocateByRecyclers();
            final Thread thread1 = new Thread(object::recycle);
            thread1.start();
            thread1.join();
            assertSame(object, ByteBufferCollector.allocateByRecyclers());
            return null;
        });
        final Thread owner = new Thread(task);
        owner.start();
        task.get();
    }

    @Test
    public void testRecycle() {
        final ByteBufferCollector object = ByteBufferCollector.allocateByRecyclers();
        object.recycle();
        final ByteBufferCollector object2 = ByteBufferCollector.allocateByRecyclers();
        Assert.assertSame(object, object2);
        object2.recycle();
    }
}
