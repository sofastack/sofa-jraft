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
package com.alipay.sofa.jraft.rhea.storage.rocksdb;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import com.alipay.sofa.jraft.rhea.TestUtil;
import com.alipay.sofa.jraft.rhea.storage.RocksDBBackupInfo;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.rocksdb.TickerType;
import org.rocksdb.WriteOptions;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.entity.LocalFileMetaOutter.LocalFileMeta;
import com.alipay.sofa.jraft.rhea.StoreEngineHelper;
import com.alipay.sofa.jraft.rhea.errors.StorageException;
import com.alipay.sofa.jraft.rhea.metadata.Region;
import com.alipay.sofa.jraft.rhea.options.MemoryDBOptions;
import com.alipay.sofa.jraft.rhea.options.RocksDBOptions;
import com.alipay.sofa.jraft.rhea.rocks.support.RocksStatistics;
import com.alipay.sofa.jraft.rhea.serialization.Serializer;
import com.alipay.sofa.jraft.rhea.serialization.Serializers;
import com.alipay.sofa.jraft.rhea.storage.BaseKVStoreClosure;
import com.alipay.sofa.jraft.rhea.storage.BatchRawKVStore;
import com.alipay.sofa.jraft.rhea.storage.KVEntry;
import com.alipay.sofa.jraft.rhea.storage.KVIterator;
import com.alipay.sofa.jraft.rhea.storage.KVOperation;
import com.alipay.sofa.jraft.rhea.storage.KVState;
import com.alipay.sofa.jraft.rhea.storage.KVStateOutputList;
import com.alipay.sofa.jraft.rhea.storage.KVStoreAccessHelper;
import com.alipay.sofa.jraft.rhea.storage.KVStoreClosure;
import com.alipay.sofa.jraft.rhea.storage.KVStoreSnapshotFile;
import com.alipay.sofa.jraft.rhea.storage.KVStoreSnapshotFileFactory;
import com.alipay.sofa.jraft.rhea.storage.LocalLock;
import com.alipay.sofa.jraft.rhea.storage.MemoryRawKVStore;
import com.alipay.sofa.jraft.rhea.storage.RawKVStore;
import com.alipay.sofa.jraft.rhea.storage.RocksRawKVStore;
import com.alipay.sofa.jraft.rhea.storage.Sequence;
import com.alipay.sofa.jraft.rhea.storage.SstColumnFamily;
import com.alipay.sofa.jraft.rhea.storage.SyncKVStore;
import com.alipay.sofa.jraft.rhea.storage.TestClosure;
import com.alipay.sofa.jraft.rhea.storage.TestSnapshotReader;
import com.alipay.sofa.jraft.rhea.storage.TestSnapshotWriter;
import com.alipay.sofa.jraft.rhea.util.ByteArray;
import com.alipay.sofa.jraft.rhea.util.Lists;
import com.alipay.sofa.jraft.rhea.util.concurrent.DistributedLock;
import com.alipay.sofa.jraft.util.BytesUtil;
import com.alipay.sofa.jraft.util.ExecutorServiceHelper;

import static com.alipay.sofa.jraft.rhea.KeyValueTool.makeKey;
import static com.alipay.sofa.jraft.rhea.KeyValueTool.makeValue;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * RocksDB unit test, covering all interfaces in {@link RocksRawKVStore}.
 *
 * @author jiachun.fjc
 */
public class RocksKVStoreTest extends BaseKVStoreTest {

    private static final String SNAPSHOT_ARCHIVE = "kv.zip";

    @Override
    @Before
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @After
    public void tearDown() throws Exception {
        super.tearDown();
    }

    /**
     * Test method: {@link RocksRawKVStore#get(byte[], KVStoreClosure)}
     */
    @Test
    public void getTest() {
        final byte[] key = makeKey("get_test");
        byte[] value = new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(key, closure);
            }
        }.apply(this.kvStore);
        assertNull(value);

        value = makeValue("get_test_value");
        this.kvStore.put(key, value, null);
        byte[] newValue = new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(key, closure);
            }
        }.apply(this.kvStore);
        assertArrayEquals(value, newValue);
    }

    /**
     * Test method: {@link RocksRawKVStore#multiGet(List, KVStoreClosure)}
     */
    @Test
    public void multiGetTest() {
        final List<byte[]> keyList = Lists.newArrayList();
        final List<byte[]> valueList = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            byte[] key = makeKey("multi_test_key_" + i);
            byte[] value = makeValue("multi_test_value_" + i);
            keyList.add(key);
            valueList.add(value);
            this.kvStore.put(key, value, null);
        }
        Map<ByteArray, byte[]> mapResult = new SyncKVStore<Map<ByteArray, byte[]>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.multiGet(keyList, closure);
            }
        }.apply(this.kvStore);
        for (int i = 0; i < keyList.size(); i++) {
            byte[] key = keyList.get(i);
            assertArrayEquals(mapResult.get(ByteArray.wrap(key)), valueList.get(i));
        }
    }

    /**
     * Test method: {@link RocksRawKVStore#localIterator()}
     */
    @Test
    public void getLocalIteratorTest() {
        final List<byte[]> keyList = Lists.newArrayList();
        final List<byte[]> valueList = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            byte[] key = makeKey("iterator_test_key_" + i);
            byte[] value = makeValue("iterator_test_value_" + i);
            keyList.add(key);
            valueList.add(value);
            this.kvStore.put(key, value, null);
        }

        final List<KVEntry> entries = Lists.newArrayList();
        try (final KVIterator it = this.kvStore.localIterator()) {
            it.seekToFirst();
            while (it.isValid()) {
                entries.add(new KVEntry(it.key(), it.value()));
                it.next();
            }
        } catch (final Exception e) {
            e.printStackTrace();
        }

        assertEquals(entries.size(), keyList.size());

        for (int i = 0; i < keyList.size(); i++) {
            assertArrayEquals(keyList.get(i), entries.get(i).getKey());
            assertArrayEquals(valueList.get(i), entries.get(i).getValue());
        }
    }

    /**
     * Test method: {@link RocksRawKVStore#containsKey(byte[], KVStoreClosure)}
     */
    @Test
    public void containsKeyTest() throws Exception {
        final byte[] key = makeKey("contains_key_test");
        Boolean isContains = new SyncKVStore<Boolean>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.containsKey(key, closure);
            }
        }.apply(this.kvStore);
        assertFalse(isContains);

        final byte[] value = makeValue("contains_key_test_value");
        this.kvStore.put(key, value, null);

        isContains = new SyncKVStore<Boolean>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.containsKey(key, closure);
            }
        }.apply(this.kvStore);
        assertTrue(isContains);

        final String snapshotPath = TestUtil.mkTempDir();
        final RocksDBBackupInfo backupInfo = this.kvStore.backupDB(snapshotPath);
        this.kvStore.restoreBackup(snapshotPath, backupInfo);

        isContains = new SyncKVStore<Boolean>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.containsKey(key, closure);
            }
        }.apply(this.kvStore);
        assertTrue(isContains);
    }

    /**
     * Test method: {@link RocksRawKVStore#scan(byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void scanTest() {
        final List<byte[]> keyList = Lists.newArrayList();
        final List<byte[]> valueList = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            byte[] key = makeKey("scan_test_key_" + i);
            byte[] value = makeValue("scan_test_value_" + i);
            keyList.add(key);
            valueList.add(value);
            this.kvStore.put(key, value, null);
        }
        for (int i = 0; i < 10; i++) {
            byte[] key = makeKey("no_scan_test_key_" + i);
            byte[] value = makeValue("no_scan_test_value_" + i);
            this.kvStore.put(key, value, null);
        }
        List<KVEntry> entries = new SyncKVStore<List<KVEntry>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.scan(makeKey("scan_test_key_"), makeKey("scan_test_key_" + 99), closure);
            }
        }.apply(this.kvStore);
        assertEquals(entries.size(), keyList.size());
        for (int i = 0; i < keyList.size(); i++) {
            assertArrayEquals(keyList.get(i), entries.get(i).getKey());
            assertArrayEquals(valueList.get(i), entries.get(i).getValue());
        }

        entries = new SyncKVStore<List<KVEntry>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.scan(null, null, closure);
            }
        }.apply(this.kvStore);
        assertEquals(entries.size(), 20);
    }

    /**
     * Test method: {@link RocksRawKVStore#reverseScan(byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void reverseScanTest() {
        final List<byte[]> keyList = Lists.newArrayList();
        final List<byte[]> valueList = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            byte[] key = makeKey("scan_test_key_" + i);
            byte[] value = makeValue("scan_test_value_" + i);
            keyList.add(key);
            valueList.add(value);
            this.kvStore.put(key, value, null);
        }
        for (int i = 0; i < 10; i++) {
            byte[] key = makeKey("no_scan_test_key_" + i);
            byte[] value = makeValue("no_scan_test_value_" + i);
            this.kvStore.put(key, value, null);
        }

        List<KVEntry> entries = new SyncKVStore<List<KVEntry>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.reverseScan(makeKey("scan_test_key_" + 99), makeKey("scan_test_key_"), closure);
            }
        }.apply(this.kvStore);
        assertEquals(entries.size(), keyList.size());
        for (int i = keyList.size() - 1; i >= 0; i--) {
            assertArrayEquals(keyList.get(i), entries.get(keyList.size() - 1 - i).getKey());
            assertArrayEquals(valueList.get(i), entries.get(keyList.size() - 1 - i).getValue());
        }

        entries = new SyncKVStore<List<KVEntry>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.reverseScan(makeKey("scan_test_key_" + 99), null, closure);
            }
        }.apply(this.kvStore);
        assertEquals(entries.size(), 20);

        entries = new SyncKVStore<List<KVEntry>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.reverseScan(null, null, closure);
            }
        }.apply(this.kvStore);
        assertEquals(entries.size(), 20);
    }

    /**
     * Test method: {@link RocksRawKVStore#getSequence(byte[], int, KVStoreClosure)}
     */
    @Test
    public void getSequenceTest() throws InterruptedException {
        final byte[] seqKey = makeKey("seq_test");
        Sequence sequence = new SyncKVStore<Sequence>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.getSequence(seqKey, 199, closure);
            }
        }.apply(this.kvStore);
        assertEquals(sequence.getStartValue(), 0);
        assertEquals(sequence.getEndValue(), 199);

        Sequence sequence2 = new SyncKVStore<Sequence>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.getSequence(seqKey, 10, closure);
            }
        }.apply(this.kvStore);
        assertEquals(sequence2.getStartValue(), 199);
        assertEquals(sequence2.getEndValue(), 209);
        this.kvStore.resetSequence(seqKey, null);
        Sequence sequence3 = new SyncKVStore<Sequence>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.getSequence(seqKey, 11, closure);
            }
        }.apply(this.kvStore);
        assertEquals(sequence3.getStartValue(), 0);
        assertEquals(sequence3.getEndValue(), 11);

        // read-only
        Sequence sequence4 = new SyncKVStore<Sequence>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.getSequence(seqKey, 0, closure);
            }
        }.apply(this.kvStore);
        assertEquals(sequence4.getStartValue(), 11);
        assertEquals(sequence4.getEndValue(), 11);

        KVStoreClosure assertFailed = new BaseKVStoreClosure() {
            @Override
            public void run(Status status) {
                assertEquals("Fail to [GET_SEQUENCE], step must >= 0", status.getErrorMsg());
            }
        };
        this.kvStore.getSequence(seqKey, -1, assertFailed);
    }

    /**
     * Test method: {@link RocksRawKVStore#getSafeEndValueForSequence(long, int)}
     */
    @Test
    public void getSafeEndValueForSequenceTest() {
        long startVal = 1;
        assertEquals(2, this.kvStore.getSafeEndValueForSequence(startVal, 1));
        startVal = Long.MAX_VALUE - 1;
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, 1));
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, 2));
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, Integer.MAX_VALUE));
        startVal = Long.MAX_VALUE;
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, 0));
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, 1));
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, 2));
        assertEquals(Long.MAX_VALUE, this.kvStore.getSafeEndValueForSequence(startVal, Integer.MAX_VALUE));
    }

    /**
     * Test method: {@link RocksRawKVStore#put(byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void putTest() {
        final byte[] key = makeKey("put_test");
        TestClosure closure = new TestClosure();
        this.kvStore.get(key, closure);
        byte[] value = (byte[]) closure.getData();
        assertNull(value);

        value = makeValue("put_test_value");
        this.kvStore.put(key, value, null);
        byte[] newValue = new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(key, closure);
            }
        }.apply(this.kvStore);
        assertArrayEquals(value, newValue);
    }

    /**
     * Test method: {@link RocksRawKVStore#getAndPut(byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void getAndPutTest() {
        final byte[] key = makeKey("put_test");
        TestClosure closure = new TestClosure();
        this.kvStore.get(key, closure);
        byte[] value = (byte[]) closure.getData();
        assertNull(value);

        value = makeValue("put_test_value");
        KVStoreClosure kvStoreClosure = new BaseKVStoreClosure() {
            @Override
            public void run(Status status) {
                assertEquals(status, Status.OK());
            }
        };
        this.kvStore.getAndPut(key, value, kvStoreClosure);
        assertNull(kvStoreClosure.getData());

        byte[] newVal = makeValue("put_test_value_new");
        this.kvStore.getAndPut(key, newVal, kvStoreClosure);
        assertArrayEquals(value, (byte[]) kvStoreClosure.getData());
    }

    /**
     * Test method: {@link RocksRawKVStore#compareAndPut(byte[], byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void compareAndPutTest() {
        final byte[] key = makeKey("put_test");
        final byte[] value = makeValue("put_test_value");
        this.kvStore.put(key, value, null);

        final byte[] update = makeValue("put_test_update");
        KVStoreClosure kvStoreClosure = new BaseKVStoreClosure() {
            @Override
            public void run(Status status) {
                assertEquals(status, Status.OK());
            }
        };
        this.kvStore.compareAndPut(key, value, update, kvStoreClosure);
        assertEquals(kvStoreClosure.getData(), Boolean.TRUE);
        byte[] newValue = new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(key, closure);
            }
        }.apply(this.kvStore);
        assertArrayEquals(update, newValue);

        this.kvStore.compareAndPut(key, value, update, kvStoreClosure);
        assertEquals(kvStoreClosure.getData(), Boolean.FALSE);

        final byte[] testNullKey = makeKey("put_test_null");
        final byte[] testNullKeyValue = makeKey("put_test_update_null");
        this.kvStore.compareAndPut(testNullKey, null, testNullKeyValue, kvStoreClosure);
        byte[] newTestNullValue = new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(testNullKey, closure);
            }
        }.apply(this.kvStore);
        assertArrayEquals(testNullKeyValue, newTestNullValue);
        this.kvStore.compareAndPut(testNullKey, testNullKeyValue, null, kvStoreClosure);
        newTestNullValue = new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(testNullKey, closure);
            }
        }.apply(this.kvStore);
        assertArrayEquals(null, newTestNullValue);
    }

    /**
     * Test method: {@link RocksRawKVStore#batchCompareAndPut(KVStateOutputList)}
     */
    @Test
    public void batchCompareAndPutTest() {
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        final int batchWriteSize = RocksRawKVStore.MAX_BATCH_WRITE_SIZE + 1;
        for (int i = 1; i <= batchWriteSize; i++) {
            final byte[] key = makeKey("put_test" + i);
            final byte[] value = makeValue("put_test_value" + i);
            kvStates.add(KVState.of(KVOperation.createPut(key, value), null));
        }
        this.kvStore.batchPut(kvStates);
        kvStates.clear();

        for (int i = 1; i <= batchWriteSize; i++) {
            final byte[] key = makeKey("put_test" + i);
            final byte[] value = makeValue("put_test_value" + i);
            final byte[] update = makeValue("put_test_update" + i);
            KVStoreClosure kvStoreClosure = new BaseKVStoreClosure() {
                @Override
                public void run(Status status) {
                    assertEquals(status, Status.OK());
                }
            };
            kvStates.add(KVState.of(KVOperation.createCompareAndPut(key, update, value), kvStoreClosure));
        }
        this.kvStore.batchCompareAndPut(kvStates);
        kvStates.forEach(kvState -> assertEquals(kvState.getDone().getData(), Boolean.FALSE));
        kvStates.clear();

        for (int i = 1; i <= batchWriteSize; i++) {
            final byte[] key = makeKey("put_test" + i);
            final byte[] value = makeValue("put_test_value" + i);
            final byte[] update = makeValue("put_test_update" + i);
            KVStoreClosure kvStoreClosure = new BaseKVStoreClosure() {
                @Override
                public void run(Status status) {
                    assertEquals(status, Status.OK());
                }
            };
            kvStates.add(KVState.of(KVOperation.createCompareAndPut(key, value, update), kvStoreClosure));
        }
        this.kvStore.batchCompareAndPut(kvStates);
        kvStates.forEach(kvState -> assertEquals(kvState.getDone().getData(), Boolean.TRUE));
    }

    /**
     * Test method: {@link RocksRawKVStore#merge(byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void mergeTest() {
        final byte[] key = BytesUtil.writeUtf8("merge_test");
        final byte[] bytes1 = BytesUtil.writeUtf8("a");
        final byte[] bytes2 = BytesUtil.writeUtf8("b");
        final byte[] bytes3 = BytesUtil.writeUtf8("c");
        final byte[] bytes4 = BytesUtil.writeUtf8("d");
        this.kvStore.put(key, bytes1, null);
        this.kvStore.merge(key, bytes2, null);
        this.kvStore.merge(key, bytes3, null);
        this.kvStore.merge(key, bytes4, null);

        final byte[] val = new SyncKVStore<byte[]>() {

            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(key, closure);
            }
        }.apply(this.kvStore);
        assertArrayEquals(BytesUtil.writeUtf8("a,b,c,d"), val);
    }

    /**
     * Test method: {@link RocksRawKVStore#put(List, KVStoreClosure)}
     */
    @Test
    public void putListTest() {
        final List<KVEntry> entries = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            entries.add(new KVEntry(makeKey("batch_put_test_key" + i), makeValue("batch_put_test_value" + i)));
        }
        this.kvStore.put(entries, null);
        final List<KVEntry> entries2 = new SyncKVStore<List<KVEntry>>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.scan(makeKey("batch_put_test_key"), makeKey("batch_put_test_key" + 99), closure);
            }
        }.apply(this.kvStore);
        assertEquals(entries.size(), entries2.size());
        for (int i = 0; i < entries.size(); i++) {
            assertArrayEquals(entries.get(i).getKey(), entries2.get(i).getKey());
            assertArrayEquals(entries.get(i).getValue(), entries2.get(i).getValue());
        }
    }

    /**
     * Test method: {@link RocksRawKVStore#putIfAbsent(byte[], byte[], KVStoreClosure)}
     */
    @Test
    public void putIfAbsentTest() {
        byte[] key = makeKey("put_if_absent_test");
        byte[] value = makeValue("put_if_absent_test_value");
        TestClosure closure = new TestClosure();
        this.kvStore.putIfAbsent(key, value, closure);
        assertNull(closure.getData());
        this.kvStore.putIfAbsent(key, value, closure);
        assertArrayEquals(value, (byte[]) closure.getData());
    }

    /**
     * Test method: {@link RocksRawKVStore#batchPutIfAbsent(KVStateOutputList)}
     */
    @Test
    public void batchPutIfAbsentTest() {
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        final int batchWriteSize = RocksRawKVStore.MAX_BATCH_WRITE_SIZE + 1;
        for (int i = 1; i <= batchWriteSize; i++) {
            final byte[] key = makeKey("put_test" + i);
            final byte[] value = makeValue("put_test_value" + i);
            KVStoreClosure kvStoreClosure = new BaseKVStoreClosure() {
                @Override
                public void run(Status status) {
                    assertEquals(status, Status.OK());
                }
            };
            kvStates.add(KVState.of(KVOperation.createPutIfAbsent(key, value), kvStoreClosure));
        }
        this.kvStore.batchPutIfAbsent(kvStates);
        kvStates.forEach(kvState -> assertNull(kvState.getDone().getData()));
        kvStates.clear();

        for (int i = 1; i <= batchWriteSize; i++) {
            final byte[] key = makeKey("put_test" + i);
            final byte[] value = makeValue("put_test_value" + i);
            KVStoreClosure kvStoreClosure = new BaseKVStoreClosure() {
                @Override
                public void run(Status status) {
                    assertEquals(status, Status.OK());
                }
            };
            kvStates.add(KVState.of(KVOperation.createPutIfAbsent(key, value), kvStoreClosure));
        }
        this.kvStore.batchPutIfAbsent(kvStates);
        kvStates.forEach(kvState -> assertArrayEquals(kvState.getOp().getValue(), (byte[]) kvState.getDone().getData()));
    }

    @Test
    public void batchCompareAndPutWithDuplicateKeysTest() {
        for (final boolean sameKeyInstance : new boolean[] { true, false }) {
            final byte[] key = makeKey("batch_cas_dup_" + sameKeyInstance);
            final byte[] start = makeValue("start");
            final byte[] a = makeValue("a");
            final byte[] b = makeValue("b");
            final byte[] c = makeValue("c");
            this.kvStore.put(key, start, null);

            final KVStateOutputList kvStates = KVStateOutputList.newInstance();
            kvStates.add(newState(KVOperation.createCompareAndPut(keyOf(key, sameKeyInstance), start, a)));
            kvStates.add(newState(KVOperation.createCompareAndPut(keyOf(key, sameKeyInstance), start, b)));
            kvStates.add(newState(KVOperation.createCompareAndPut(keyOf(key, sameKeyInstance), a, b)));
            kvStates.add(newState(KVOperation.createCompareAndPut(keyOf(key, sameKeyInstance), a, c)));
            kvStates.add(newState(KVOperation.createCompareAndPut(keyOf(key, sameKeyInstance), b, c)));
            this.kvStore.batchCompareAndPut(kvStates);

            assertResults(kvStates, true, false, true, false, true);
            assertArrayEquals(c, getValue(this.kvStore, key));
        }
    }

    @Test
    public void batchCompareAndPutWithDeleteTest() {
        final byte[] key = makeKey("batch_cas_delete");
        final byte[] v0 = makeValue("v0");
        final byte[] v1 = makeValue("v1");
        final byte[] v2 = makeValue("v2");
        this.kvStore.put(key, v0, null);

        // KVOperation.createCompareAndPut rejects null, but compareAndPut treats a null update as a delete
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(newState(new KVOperation(key, null, v0, KVOperation.COMPARE_PUT)));
        kvStates.add(newState(KVOperation.createCompareAndPut(key.clone(), v0, v1)));
        kvStates.add(newState(new KVOperation(key.clone(), v2, null, KVOperation.COMPARE_PUT)));
        this.kvStore.batchCompareAndPut(kvStates);

        assertResults(kvStates, true, false, true);
        assertArrayEquals(v2, getValue(this.kvStore, key));
    }

    @Test
    public void batchCompareAndPutChainAcrossSegmentsTest() {
        final byte[] key = makeKey("batch_cas_segments");
        final int size = RocksRawKVStore.MAX_BATCH_WRITE_SIZE * 2 + 1;
        this.kvStore.put(key, makeValue("v0"), null);

        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        final Object[] expected = new Object[size];
        for (int i = 0; i < size; i++) {
            final byte[] expect = makeValue("v" + i);
            final byte[] update = makeValue("v" + (i + 1));
            kvStates.add(newState(KVOperation.createCompareAndPut(keyOf(key, i % 2 == 0), expect, update)));
            expected[i] = true;
        }
        this.kvStore.batchCompareAndPut(kvStates);

        assertResults(kvStates, expected);
        assertArrayEquals(makeValue("v" + size), getValue(this.kvStore, key));
    }

    @Test
    public void batchPutIfAbsentWithDuplicateKeysTest() {
        for (final boolean sameKeyInstance : new boolean[] { true, false }) {
            final byte[] key = makeKey("batch_pia_dup_" + sameKeyInstance);
            final byte[] v1 = makeValue("v1");
            final byte[] v2 = makeValue("v2");
            final byte[] v3 = makeValue("v3");

            final KVStateOutputList kvStates = KVStateOutputList.newInstance();
            kvStates.add(newState(KVOperation.createPutIfAbsent(keyOf(key, sameKeyInstance), v1)));
            kvStates.add(newState(KVOperation.createPutIfAbsent(keyOf(key, sameKeyInstance), v2)));
            kvStates.add(newState(KVOperation.createPutIfAbsent(keyOf(key, sameKeyInstance), v3)));
            final long keysRead = RocksStatistics.getTickerCount(this.kvStore, TickerType.NUMBER_MULTIGET_KEYS_READ);
            this.kvStore.batchPutIfAbsent(kvStates);

            assertEquals(keysRead + 1,
                RocksStatistics.getTickerCount(this.kvStore, TickerType.NUMBER_MULTIGET_KEYS_READ));
            assertResults(kvStates, null, v1, v1);
            assertArrayEquals(v1, getValue(this.kvStore, key));

            final Object secondResult = kvStates.get(1).getDone().getData();
            final Object thirdResult = kvStates.get(2).getDone().getData();
            assertNotSame(v1, secondResult);
            assertNotSame(v1, thirdResult);
            assertNotSame(secondResult, thirdResult);
        }
    }

    @Test
    public void batchGetAndPutWithDuplicateKeysTest() {
        for (final boolean sameKeyInstance : new boolean[] { true, false }) {
            final byte[] key = makeKey("batch_gap_dup_" + sameKeyInstance);
            final byte[] v0 = makeValue("v0");
            final byte[] v1 = makeValue("v1");
            final byte[] v2 = makeValue("v2");
            final byte[] v3 = makeValue("v3");
            this.kvStore.put(key, v0, null);

            final byte[][] storedOnFirstCallback = new byte[1][];
            final KVStateOutputList kvStates = KVStateOutputList.newInstance();
            kvStates.add(KVState.of(KVOperation.createGetAndPut(keyOf(key, sameKeyInstance), v1),
                new CountingClosure() {
                    @Override
                    public void run(final Status status) {
                        super.run(status);
                        storedOnFirstCallback[0] = getValue(kvStore, key);
                    }
                }));
            kvStates.add(newState(KVOperation.createGetAndPut(keyOf(key, sameKeyInstance), v2)));
            kvStates.add(newState(KVOperation.createGetAndPut(keyOf(key, sameKeyInstance), v3)));
            this.kvStore.batchGetAndPut(kvStates);

            assertResults(kvStates, v0, v1, v2);
            assertArrayEquals(v3, storedOnFirstCallback[0]);
            assertArrayEquals(v3, getValue(this.kvStore, key));

            v1[0]++;
            assertArrayEquals(makeValue("v1"), (byte[]) kvStates.get(1).getDone().getData());
        }
    }

    @Test
    public void batchGetAndPutWithSharedClosureTest() {
        final byte[] key1 = makeKey("batch_gap_shared_1");
        final byte[] key2 = makeKey("batch_gap_shared_2");
        final byte[] a = makeValue("a");
        final byte[] b = makeValue("b");
        this.kvStore.put(key1, a, null);
        this.kvStore.put(key2, b, null);

        final List<byte[]> results = Lists.newArrayList();
        final KVStoreClosure closure = new BaseKVStoreClosure() {
            @Override
            public void run(final Status status) {
                assertTrue(status.isOk());
                results.add((byte[]) getData());
            }
        };
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(KVState.of(KVOperation.createGetAndPut(key1, makeValue("c")), closure));
        kvStates.add(KVState.of(KVOperation.createGetAndPut(key2, makeValue("c")), closure));
        this.kvStore.batchGetAndPut(kvStates);

        assertEquals(2, results.size());
        assertArrayEquals(a, results.get(0));
        assertArrayEquals(b, results.get(1));
    }

    @Test
    public void batchGetAndPutWithFailedWriteTest() {
        final byte[] key = makeKey("batch_gap_failed_write");
        final byte[] v0 = makeValue("v0");
        this.kvStore.put(key, v0, null);

        // RocksDB rejects sync writes without WAL, while reads still succeed
        final WriteOptions writeOptions = TestUtil.getByName(this.kvStore, "writeOptions", WriteOptions.class);
        writeOptions.setDisableWAL(true).setSync(true);
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(newState(KVOperation.createGetAndPut(key, makeValue("v1"))));
        kvStates.add(newState(KVOperation.createGetAndPut(key, makeValue("v2"))));
        try {
            this.kvStore.batchGetAndPut(kvStates);
            fail("the write should fail");
        } catch (final StorageException ignored) {
            // expected
        }

        for (final KVState kvState : kvStates) {
            assertEquals(0, ((CountingClosure) kvState.getDone()).runCount);
        }
        assertArrayEquals(v0, getValue(this.kvStore, key));
    }

    @Test
    public void batchCompareAndPutWithSharedClosureTest() {
        final byte[] key = makeKey("batch_cas_shared");
        final byte[] start = makeValue("start");
        final byte[] a = makeValue("a");
        final byte[] b = makeValue("b");
        this.kvStore.put(key, start, null);

        final List<Boolean> results = Lists.newArrayList();
        final KVStoreClosure closure = new BaseKVStoreClosure() {
            @Override
            public void run(final Status status) {
                assertTrue(status.isOk());
                results.add((Boolean) getData());
            }
        };
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(KVState.of(KVOperation.createCompareAndPut(key, start, a), closure));
        kvStates.add(KVState.of(KVOperation.createCompareAndPut(key.clone(), start, b), closure));
        this.kvStore.batchCompareAndPut(kvStates);

        assertEquals(2, results.size());
        assertEquals(Boolean.TRUE, results.get(0));
        assertEquals(Boolean.FALSE, results.get(1));
        assertArrayEquals(a, getValue(this.kvStore, key));
    }

    @Test
    public void batchCompareAndPutWithFailedWriteTest() {
        final byte[] key = makeKey("batch_cas_failed_write");
        final byte[] v0 = makeValue("v0");
        final byte[] v1 = makeValue("v1");
        this.kvStore.put(key, v0, null);

        final WriteOptions writeOptions = TestUtil.getByName(this.kvStore, "writeOptions", WriteOptions.class);
        writeOptions.setDisableWAL(true).setSync(true);
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(newState(KVOperation.createCompareAndPut(key, v0, v1)));
        kvStates.add(newState(KVOperation.createCompareAndPut(key, v1, makeValue("v2"))));
        try {
            this.kvStore.batchCompareAndPut(kvStates);
            fail("the write should fail");
        } catch (final StorageException ignored) {
            // expected
        }

        for (final KVState kvState : kvStates) {
            assertEquals(0, ((CountingClosure) kvState.getDone()).runCount);
            assertNull(kvState.getDone().getData());
        }
        assertArrayEquals(v0, getValue(this.kvStore, key));
    }

    @Test
    public void batchPutIfAbsentWithSharedClosureTest() {
        final byte[] key = makeKey("batch_pia_shared");
        final byte[] a = makeValue("a");
        final byte[] b = makeValue("b");

        final List<byte[]> results = Lists.newArrayList();
        final KVStoreClosure closure = new BaseKVStoreClosure() {
            @Override
            public void run(final Status status) {
                assertTrue(status.isOk());
                results.add((byte[]) getData());
            }
        };
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(KVState.of(KVOperation.createPutIfAbsent(key, a), closure));
        kvStates.add(KVState.of(KVOperation.createPutIfAbsent(key.clone(), b), closure));
        this.kvStore.batchPutIfAbsent(kvStates);

        assertEquals(2, results.size());
        assertNull(results.get(0));
        assertArrayEquals(a, results.get(1));
        assertArrayEquals(a, getValue(this.kvStore, key));
    }

    @Test
    public void batchPutIfAbsentWithFailedWriteTest() {
        final byte[] key = makeKey("batch_pia_failed_write");

        final WriteOptions writeOptions = TestUtil.getByName(this.kvStore, "writeOptions", WriteOptions.class);
        writeOptions.setDisableWAL(true).setSync(true);
        final KVStateOutputList kvStates = KVStateOutputList.newInstance();
        kvStates.add(newState(KVOperation.createPutIfAbsent(key, makeValue("v1"))));
        kvStates.add(newState(KVOperation.createPutIfAbsent(key, makeValue("v2"))));
        try {
            this.kvStore.batchPutIfAbsent(kvStates);
            fail("the write should fail");
        } catch (final StorageException ignored) {
            // expected
        }

        for (final KVState kvState : kvStates) {
            assertEquals(0, ((CountingClosure) kvState.getDone()).runCount);
            assertNull(kvState.getDone().getData());
        }
        assertNull(getValue(this.kvStore, key));
    }

    /**
     * Follower replay has no closures and deserializes a distinct key array for every log entry.
     */
    @Test
    public void batchWithDuplicateKeysOnFollowerTest() {
        final byte[] casKey = makeKey("follower_cas");
        final byte[] piaKey = makeKey("follower_pia");
        final byte[] gapKey = makeKey("follower_gap");
        final byte[] start = makeValue("start");
        final byte[] a = makeValue("a");
        final byte[] b = makeValue("b");
        this.kvStore.put(casKey, start, null);

        final KVStateOutputList casStates = KVStateOutputList.newInstance();
        casStates.add(KVState.of(KVOperation.createCompareAndPut(casKey.clone(), start, a), null));
        casStates.add(KVState.of(KVOperation.createCompareAndPut(casKey.clone(), start, b), null));
        this.kvStore.batchCompareAndPut(casStates);
        assertArrayEquals(a, getValue(this.kvStore, casKey));

        final KVStateOutputList piaStates = KVStateOutputList.newInstance();
        piaStates.add(KVState.of(KVOperation.createPutIfAbsent(piaKey.clone(), a), null));
        piaStates.add(KVState.of(KVOperation.createPutIfAbsent(piaKey.clone(), b), null));
        this.kvStore.batchPutIfAbsent(piaStates);
        assertArrayEquals(a, getValue(this.kvStore, piaKey));

        final KVStateOutputList gapStates = KVStateOutputList.newInstance();
        gapStates.add(KVState.of(KVOperation.createGetAndPut(gapKey.clone(), a), null));
        gapStates.add(KVState.of(KVOperation.createGetAndPut(gapKey.clone(), b), null));
        this.kvStore.batchGetAndPut(gapStates);
        assertArrayEquals(b, getValue(this.kvStore, gapKey));
    }

    /**
     * Random batches with duplicate keys must match one-by-one execution on RocksDB and the
     * memory store, both in every closure result and in the final state.
     */
    @Test
    public void batchMatchesSequentialExecutionTest() throws Exception {
        final RocksRawKVStore sequentialStore = new RocksRawKVStore("sequential");
        final RocksDBOptions sequentialOptions = new RocksDBOptions();
        final File sequentialPath = getTempDir();
        sequentialOptions.setDbPath(sequentialPath.getAbsolutePath());
        final MemoryRawKVStore memoryStore = new MemoryRawKVStore();
        try {
            assertTrue(sequentialStore.init(sequentialOptions));
            assertTrue(memoryStore.init(new MemoryDBOptions()));
            final byte[][] keys = new byte[4][];
            final byte[][] values = new byte[4][];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = makeKey("diff_key_" + i);
                values[i] = makeValue("diff_value_" + i);
            }
            final byte[] types = { KVOperation.COMPARE_PUT, KVOperation.PUT_IF_ABSENT, KVOperation.GET_PUT };
            final Serializer serializer = Serializers.getDefault();
            final Random random = new Random(1284);
            for (int round = 0; round < 200; round++) {
                final byte type = types[random.nextInt(types.length)];
                final int size = random.nextInt(3) == 0 ? 1 + random.nextInt(RocksRawKVStore.MAX_BATCH_WRITE_SIZE * 2)
                    : 1 + random.nextInt(8);
                final KVStateOutputList batchStates = KVStateOutputList.newInstance();
                final KVStateOutputList sequentialStates = KVStateOutputList.newInstance();
                final KVStateOutputList memoryStates = KVStateOutputList.newInstance();
                for (int i = 0; i < size; i++) {
                    final byte[] key = keyOf(keys[random.nextInt(keys.length)], random.nextBoolean());
                    final KVOperation op = randomOp(random, type, key, values);
                    // like a follower, the reference stores get their own copy of the operation
                    final byte[] log = serializer.writeObject(op);
                    batchStates.add(newState(op));
                    sequentialStates.add(newState(serializer.readObject(log, KVOperation.class)));
                    memoryStates.add(newState(serializer.readObject(log, KVOperation.class)));
                }
                applyBatch(this.kvStore, type, batchStates);
                for (final KVState kvState : sequentialStates) {
                    applyOne(sequentialStore, kvState);
                }
                applyBatch(memoryStore, type, memoryStates);

                final String message = "round " + round;
                for (int i = 0; i < size; i++) {
                    final Object expected = resultOf(sequentialStates.get(i).getDone(), message);
                    assertSameResult(message + ", op " + i, expected, resultOf(batchStates.get(i).getDone(), message));
                    assertSameResult(message + ", op " + i, expected, resultOf(memoryStates.get(i).getDone(), message));
                }
                for (final byte[] key : keys) {
                    final byte[] expected = getValue(sequentialStore, key);
                    assertArrayEquals(message, expected, getValue(this.kvStore, key));
                    assertArrayEquals(message, expected, getValue(memoryStore, key));
                }
            }
        } finally {
            sequentialStore.shutdown();
            memoryStore.shutdown();
            FileUtils.forceDelete(sequentialPath);
        }
    }

    private static KVOperation randomOp(final Random random, final byte type, final byte[] key, final byte[][] values) {
        final byte[] value = values[random.nextInt(values.length)];
        switch (type) {
            case KVOperation.COMPARE_PUT:
                final byte[] expect = random.nextInt(5) == 0 ? null : values[random.nextInt(values.length)];
                final byte[] update = random.nextInt(5) == 0 ? null : value;
                return new KVOperation(key, update, expect, KVOperation.COMPARE_PUT);
            case KVOperation.PUT_IF_ABSENT:
                return KVOperation.createPutIfAbsent(key, value);
            default:
                return KVOperation.createGetAndPut(key, value);
        }
    }

    private static void applyBatch(final BatchRawKVStore<?> store, final byte type, final KVStateOutputList kvStates) {
        switch (type) {
            case KVOperation.COMPARE_PUT:
                store.batchCompareAndPut(kvStates);
                break;
            case KVOperation.PUT_IF_ABSENT:
                store.batchPutIfAbsent(kvStates);
                break;
            default:
                store.batchGetAndPut(kvStates);
        }
    }

    private static void applyOne(final RawKVStore store, final KVState kvState) {
        final KVOperation op = kvState.getOp();
        switch (op.getOp()) {
            case KVOperation.COMPARE_PUT:
                store.compareAndPut(op.getKey(), op.getExpect(), op.getValue(), kvState.getDone());
                break;
            case KVOperation.PUT_IF_ABSENT:
                store.putIfAbsent(op.getKey(), op.getValue(), kvState.getDone());
                break;
            default:
                store.getAndPut(op.getKey(), op.getValue(), kvState.getDone());
        }
    }

    private static byte[] keyOf(final byte[] key, final boolean sameInstance) {
        return sameInstance ? key : key.clone();
    }

    private static KVState newState(final KVOperation op) {
        return KVState.of(op, new CountingClosure());
    }

    private static Object resultOf(final KVStoreClosure done, final String message) {
        final CountingClosure closure = (CountingClosure) done;
        assertEquals(message, 1, closure.runCount);
        assertTrue(message, closure.status.isOk());
        return closure.result;
    }

    private static void assertResults(final List<KVState> kvStates, final Object... expected) {
        assertEquals(expected.length, kvStates.size());
        for (int i = 0; i < expected.length; i++) {
            final String message = "op " + i;
            assertSameResult(message, expected[i], resultOf(kvStates.get(i).getDone(), message));
        }
    }

    private static void assertSameResult(final String message, final Object expected, final Object actual) {
        if (expected instanceof byte[] || actual instanceof byte[]) {
            assertArrayEquals(message, (byte[]) expected, (byte[]) actual);
        } else {
            assertEquals(message, expected, actual);
        }
    }

    private static byte[] getValue(final RawKVStore store, final byte[] key) {
        final CountingClosure closure = new CountingClosure();
        store.get(key, closure);
        return (byte[]) resultOf(closure, "get");
    }

    private static class CountingClosure extends BaseKVStoreClosure {

        private int    runCount;
        private Status status;
        private Object result;

        @Override
        public void run(final Status status) {
            this.runCount++;
            this.status = status;
            final Object data = getData();
            this.result = data instanceof byte[] ? ((byte[]) data).clone() : data;
        }
    }

    /**
     * Test method: {@link RocksRawKVStore#tryLockWith(byte[], byte[], boolean, DistributedLock.Acquirer, KVStoreClosure)}
     */
    @Test
    public void tryLockWith() throws InterruptedException {
        byte[] lockKey = makeKey("lock_test");
        final DistributedLock<byte[]> lock = new LocalLock(lockKey, 3, TimeUnit.SECONDS, this.kvStore);
        assertNotNull(lock);
        assertTrue(lock.tryLock());
        assertTrue(lock.tryLock());
        assertTrue(lock.tryLock(3001, TimeUnit.MILLISECONDS));
        final CountDownLatch latch = new CountDownLatch(1);
        new Thread(() -> {
            final DistributedLock<byte[]> lock2 = new LocalLock(lockKey, 3, TimeUnit.SECONDS, this.kvStore);
            try {
                assertFalse(lock2.tryLock());
            } finally {
                latch.countDown();
            }
        }, "lock1-thread").start();
        latch.await();
        lock.unlock();
        assertTrue(lock.tryLock());
        lock.unlock();
    }

    /**
     * A lock request can be applied and its reply lost, for example when the leader steps down right after applying
     * it. The client then sends the same request again, and that request must get the lock it already holds.
     */
    @Test
    public void tryLockWithRetriedFirstRequest() {
        final byte[] lockKey = makeKey("retried_lock_test");
        final DistributedLock.Acquirer acquirer = new DistributedLock.Acquirer("retried-acquirer", 3000);
        acquirer.setLockingTimestamp(System.currentTimeMillis());
        TestClosure closure = new TestClosure();
        this.kvStore.tryLockWith(lockKey, lockKey, false, acquirer, closure);
        assertTrue(((DistributedLock.Owner) closure.getData()).isSuccess());

        // the reply was lost, so the acquirer was not updated; the same request is sent again
        acquirer.setLockingTimestamp(System.currentTimeMillis());
        closure = new TestClosure();
        this.kvStore.tryLockWith(lockKey, lockKey, false, acquirer, closure);
        final DistributedLock.Owner owner = (DistributedLock.Owner) closure.getData();
        assertTrue(owner.isSuccess());
        // the acquirer has seen one acquisition, so one unlock must release the lock
        assertEquals(1, owner.getAcquires());

        // another acquirer still cannot get the lock
        final DistributedLock.Acquirer other = new DistributedLock.Acquirer("other-acquirer", 3000);
        other.setLockingTimestamp(System.currentTimeMillis());
        closure = new TestClosure();
        this.kvStore.tryLockWith(lockKey, lockKey, false, other, closure);
        assertFalse(((DistributedLock.Owner) closure.getData()).isSuccess());
    }

    @SuppressWarnings("unchecked")
    @Test
    public void deleteTest() {
        final List<KVEntry> entries = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            entries.add(new KVEntry(makeKey("del_test" + i), makeValue("del_test_value")));
        }
        this.kvStore.put(entries, null);
        this.kvStore.delete(makeKey("del_test5"), null);
        TestClosure closure = new TestClosure();
        this.kvStore.scan(makeKey("del_test"), makeKey("del_test" + 99), closure);
        List<KVEntry> entries2 = (List<KVEntry>) closure.getData();
        assertEquals(entries.size() - 1, entries2.size());
        closure = new TestClosure();
        this.kvStore.get(makeKey("del_test5"), closure);
        byte[] value = (byte[]) closure.getData();
        assertNull(value);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void deleteRangeTest() {
        final List<KVEntry> entries = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            entries.add(new KVEntry(makeKey("del_range_test" + i), makeValue("del_range_test" + i)));
        }
        this.kvStore.put(entries, null);
        // delete [del_range_test5, del_range_test8)
        this.kvStore.deleteRange(makeKey("del_range_test5"), makeKey("del_range_test8"), null);
        TestClosure closure = new TestClosure();
        this.kvStore.scan(makeKey("del_range_test"), makeKey("del_range_test" + 99), closure);
        final List<KVEntry> entries2 = (List<KVEntry>) closure.getData();
        assertEquals(entries.size() - 3, entries2.size());
        closure = new TestClosure();
        this.kvStore.get(makeKey("del_range_test5"), closure);
        byte[] value = (byte[]) closure.getData();
        assertNull(value);
        closure = new TestClosure();
        this.kvStore.get(makeKey("del_range_test6"), closure);
        value = (byte[]) closure.getData();
        assertNull(value);
        closure = new TestClosure();
        this.kvStore.get(makeKey("del_range_test7"), closure);
        value = (byte[]) closure.getData();
        assertNull(value);
        closure = new TestClosure();
        this.kvStore.get(makeKey("del_range_test8"), closure);
        value = (byte[]) closure.getData();
        assertNotNull(value);
    }

    /**
     * Test method: {@link RocksRawKVStore#delete(List, KVStoreClosure)}
     */
    @SuppressWarnings("unchecked")
    @Test
    public void deleteListTest() {
        final List<KVEntry> entries = Lists.newArrayList();
        final List<byte[]> keys = Lists.newArrayList();
        for (int i = 0; i < 10; i++) {
            final byte[] key = makeKey("batch_del_test" + i);
            entries.add(new KVEntry(key, makeValue("batch_del_test_value")));
            keys.add(key);
        }
        this.kvStore.put(entries, null);
        this.kvStore.delete(keys, null);
        TestClosure closure = new TestClosure();
        this.kvStore.scan(makeKey("batch_del_test"), makeKey("batch_del_test" + 99), closure);
        List<KVEntry> entries2 = (List<KVEntry>) closure.getData();
        assertEquals(0, entries2.size());
        for (int i = 0; i < keys.size(); i++) {
            closure = new TestClosure();
            this.kvStore.get(keys.get(i), closure);
            byte[] value = (byte[]) closure.getData();
            assertNull(value);
        }
    }

    @Test
    public void slowSnapshotTest() throws Exception {
        this.dbOptions.setFastSnapshot(false);
        snapshotTest();
    }

    @Test
    public void fastSnapshotTest() throws Exception {
        this.dbOptions.setFastSnapshot(true);
        snapshotTest();
    }

    public void snapshotTest() throws Exception {
        final File backupDir = new File("backup");
        if (backupDir.exists()) {
            FileUtils.deleteDirectory(backupDir);
        }
        FileUtils.forceMkdir(backupDir);
        for (int i = 0; i < 100000; i++) {
            final String v = String.valueOf(i);
            this.kvStore.put(makeKey(v), makeValue(v), null);
        }

        final Region region = new Region();
        KVStoreSnapshotFile kvStoreSnapshotFile = KVStoreSnapshotFileFactory.getKVStoreSnapshotFile(this.kvStore);
        final ExecutorService snapshotPool = StoreEngineHelper.createSnapshotExecutor(1, 2);
        final TestSnapshotWriter snapshotWriter = new TestSnapshotWriter(backupDir.getAbsolutePath());
        final CountDownLatch latch = new CountDownLatch(1);
        final Closure done = status -> {
            assertTrue(status.isOk());
            latch.countDown();
        };
        kvStoreSnapshotFile.save(snapshotWriter, region, done, snapshotPool);
        latch.await();
        final LocalFileMeta meta = (LocalFileMeta) snapshotWriter.getFileMeta(SNAPSHOT_ARCHIVE);
        assertNotNull(meta);

        assertNotNull(get(makeKey("1")));

        this.kvStore.put(makeKey("100001"), makeValue("100001"), null);
        assertNotNull(get(makeKey("100001")));

        this.kvStore.shutdown();
        FileUtils.deleteDirectory(new File(this.tempPath));
        FileUtils.forceMkdir(new File(this.tempPath));
        this.kvStore = new RocksRawKVStore("test");
        this.kvStore.init(this.dbOptions);

        assertNull(get(makeKey("1")));

        final TestSnapshotReader snapshotReader = new TestSnapshotReader(snapshotWriter.metaTable, backupDir.getAbsolutePath());
        kvStoreSnapshotFile = KVStoreSnapshotFileFactory.getKVStoreSnapshotFile(this.kvStore);
        final boolean ret = kvStoreSnapshotFile.load(snapshotReader, region);
        assertTrue(ret);

        for (int i = 0; i < 100000; i++) {
            final String v = String.valueOf(i);
            assertArrayEquals(makeValue(v), get(makeKey(v)));
        }

        // key[100001] is put after the snapshot, so key[100001] should not exist.
        assertNull(get(makeKey("100001")));

        FileUtils.deleteDirectory(backupDir);
        ExecutorServiceHelper.shutdownAndAwaitTermination(snapshotPool);
    }

    private byte[] get(final byte[] key) {
        return new SyncKVStore<byte[]>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.get(key, closure);
            }
        }.apply(this.kvStore);
    }

    @Test
    public void syncMultiGroupSnapshotTest() throws Exception {
        this.dbOptions.setAsyncSnapshot(false);
        multiGroupSnapshotTest();
    }

    @Test
    public void asyncMultiGroupSnapshotTest() throws Exception {
        this.dbOptions.setAsyncSnapshot(true);
        multiGroupSnapshotTest();
    }

    public void multiGroupSnapshotTest() throws Exception {
        final File backupDir = new File("multi-backup");
        if (backupDir.exists()) {
            FileUtils.deleteDirectory(backupDir);
        }

        final List<Region> regions = Lists.newArrayList();
        regions.add(new Region(1, makeKey("0"), makeKey("1"), null, null));
        regions.add(new Region(2, makeKey("1"), makeKey("2"), null, null));
        regions.add(new Region(3, makeKey("2"), makeKey("3"), null, null));
        regions.add(new Region(4, makeKey("3"), makeKey("4"), null, null));
        regions.add(new Region(5, makeKey("4"), makeKey("5"), null, null));

        for (int i = 0; i < 5; i++) {
            final String v = String.valueOf(i);
            this.kvStore.put(makeKey(v), makeValue(v), null);
        }
        for (int i = 0; i < 5; i++) {
            this.kvStore.getSequence(makeKey(i + "_seq_test"), 10, null);
        }

        KVStoreSnapshotFile kvStoreSnapshotFile = KVStoreSnapshotFileFactory.getKVStoreSnapshotFile(this.kvStore);
        final ExecutorService snapshotPool = StoreEngineHelper.createSnapshotExecutor(1, 5);
        final List<TestSnapshotWriter> writers = Lists.newArrayList();
        for (int i = 0; i < 4; i++) {
            final Path p = Paths.get(backupDir.getAbsolutePath(), String.valueOf(i));
            final TestSnapshotWriter snapshotWriter = new TestSnapshotWriter(p.toString());
            writers.add(snapshotWriter);
            final CountDownLatch latch = new CountDownLatch(1);
            final Closure done = status -> {
                assertTrue(status.isOk());
                latch.countDown();
            };
            kvStoreSnapshotFile.save(snapshotWriter, regions.get(i), done, snapshotPool);
            latch.await();
            final LocalFileMeta meta = (LocalFileMeta) snapshotWriter.getFileMeta(SNAPSHOT_ARCHIVE);
            assertNotNull(meta);
        }

        this.kvStore.shutdown();
        FileUtils.deleteDirectory(new File(this.tempPath));
        FileUtils.forceMkdir(new File(this.tempPath));
        this.kvStore = new RocksRawKVStore("test");
        this.kvStore.init(this.dbOptions);

        kvStoreSnapshotFile = KVStoreSnapshotFileFactory.getKVStoreSnapshotFile(this.kvStore);
        for (int i = 0; i < 4; i++) {
            final Path p = Paths.get(backupDir.getAbsolutePath(), String.valueOf(i));
            final TestSnapshotReader snapshotReader = new TestSnapshotReader(writers.get(i).metaTable, p.toString());
            final boolean ret = kvStoreSnapshotFile.load(snapshotReader, regions.get(i));
            assertTrue(ret);
        }

        for (int i = 0; i < 4; i++) {
            final String v = String.valueOf(i);
            final byte[] seqKey = makeKey(i + "_seq_test");
            assertArrayEquals(makeValue(v), get(makeKey(v)));
            final Sequence sequence = new SyncKVStore<Sequence>() {
                @Override
                public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                    kvStore.getSequence(seqKey, 10, closure);
                }
            }.apply(this.kvStore);
            assertEquals(10L, sequence.getStartValue());
            assertEquals(20L, sequence.getEndValue());
        }

        assertNull(get(makeKey("5")));
        final Sequence sequence = new SyncKVStore<Sequence>() {
            @Override
            public void execute(RawKVStore kvStore, KVStoreClosure closure) {
                kvStore.getSequence(makeKey("4_seq_test"), 10, closure);
            }
        }.apply(this.kvStore);
        assertEquals(0L, sequence.getStartValue());

        FileUtils.deleteDirectory(backupDir);
        ExecutorServiceHelper.shutdownAndAwaitTermination(snapshotPool);
    }

    @Test
    public void statisticsTest() throws Exception {
        // put
        putTest();

        // close db
        Method closeRocksDB = this.kvStore.getClass().getDeclaredMethod("closeRocksDB");
        closeRocksDB.setAccessible(true);
        closeRocksDB.invoke(this.kvStore);
        Thread.sleep(5000);

        // open db
        Method openRocksDB = this.kvStore.getClass().getDeclaredMethod("openRocksDB", RocksDBOptions.class);
        openRocksDB.setAccessible(true);
        openRocksDB.invoke(this.kvStore, super.dbOptions);

        // get
        getTest();
    }

    @Test
    public void getApproximateKeysInRangeTest() {
        final List<KVEntry> entries = Lists.newArrayList();
        for (int i = 0; i < 10000; i++) {
            entries.add(new KVEntry(makeKey("approximate_test" + i), makeValue("approximate_test_value")));
        }
        this.kvStore.put(entries, null);

        long approximateKeys = this.kvStore.getApproximateKeysInRange(makeKey("approximate_test" + 9999), null);
        assertEquals(1, approximateKeys);
        approximateKeys = this.kvStore.getApproximateKeysInRange(null, makeKey("approximate_test" + 9999));
        assertEquals(10000, approximateKeys);
        approximateKeys = this.kvStore.getApproximateKeysInRange(makeKey("approximate_test" + 9990),
            makeKey("approximate_test" + 9999));
        assertEquals(10, approximateKeys);
    }

    @Test
    public void jumpOverTest() {
        final List<KVEntry> entries = Lists.newArrayList();
        for (int i = 0; i < 10000; i++) {
            entries.add(new KVEntry(makeKey("approximate_test" + i), makeValue("approximate_test_value")));
        }
        this.kvStore.put(entries, null);
        final byte[] endKey = this.kvStore.jumpOver(makeKey("approximate_test0000"), 1000);
        final long approximateKeys = this.kvStore.getApproximateKeysInRange(makeKey("approximate_test0000"), endKey);
        assertEquals(1000, approximateKeys, 100);
    }

    @Test
    public void initFencingTokenTest() throws Exception {
        final Method getNextFencingMethod = RocksRawKVStore.class
            .getDeclaredMethod("getNextFencingToken", byte[].class);
        getNextFencingMethod.setAccessible(true);
        final List<byte[]> parentKeys = Lists.newArrayList();
        parentKeys.add(null); // startKey == null
        parentKeys.add(BytesUtil.writeUtf8("parent"));
        for (int i = 0; i < 2; i++) {
            final byte[] parentKey = parentKeys.get(i);
            final byte[] childKey = BytesUtil.writeUtf8("child");
            assertEquals(1L, getNextFencingMethod.invoke(this.kvStore, (Object) parentKey));
            assertEquals(2L, getNextFencingMethod.invoke(this.kvStore, (Object) parentKey));
            this.kvStore.initFencingToken(parentKey, childKey);
            assertEquals(3L, getNextFencingMethod.invoke(this.kvStore, (Object) childKey));
            assertEquals(4L, getNextFencingMethod.invoke(this.kvStore, (Object) childKey));
        }
    }

    @Test
    public void sstFilesTest() throws IOException {
        for (int i = 0; i < 10000; i++) {
            byte[] bytes = BytesUtil.writeUtf8(String.valueOf(i));
            this.kvStore.put(bytes, bytes, null);
        }
        this.kvStore.getSequence(BytesUtil.writeUtf8("seq"), 100, null);
        final File defaultSstFile = new File("default.sst");
        final File seqSstFile = new File("seq.sst");
        final File lockingFile = new File("locking.sst");
        final File fencingFile = new File("fencing.sst");
        if (defaultSstFile.exists()) {
            FileUtils.forceDelete(defaultSstFile);
        }
        if (seqSstFile.exists()) {
            FileUtils.forceDelete(seqSstFile);
        }
        if (lockingFile.exists()) {
            FileUtils.forceDelete(lockingFile);
        }
        if (fencingFile.exists()) {
            FileUtils.forceDelete(fencingFile);
        }
        final EnumMap<SstColumnFamily, File> sstFileTable = new EnumMap<>(SstColumnFamily.class);
        sstFileTable.put(SstColumnFamily.DEFAULT, defaultSstFile);
        sstFileTable.put(SstColumnFamily.SEQUENCE, seqSstFile);
        sstFileTable.put(SstColumnFamily.LOCKING, lockingFile);
        sstFileTable.put(SstColumnFamily.FENCING, fencingFile);
        KVStoreAccessHelper.createSstFiles(this.kvStore, sstFileTable, null, null);
        // remove keys
        for (int i = 0; i < 10000; i++) {
            byte[] bytes = BytesUtil.writeUtf8(String.valueOf(i));
            this.kvStore.delete(bytes, null);
        }
        this.kvStore.resetSequence(BytesUtil.writeUtf8("seq"), null);

        for (int i = 0; i < 10000; i++) {
            byte[] bytes = BytesUtil.writeUtf8(String.valueOf(i));
            TestClosure closure = new TestClosure();
            this.kvStore.get(bytes, closure);
            assertNull(closure.getData());
        }
        KVStoreAccessHelper.ingestSstFiles(this.kvStore, sstFileTable);
        if (defaultSstFile.exists()) {
            FileUtils.forceDelete(defaultSstFile);
        }
        if (seqSstFile.exists()) {
            FileUtils.forceDelete(seqSstFile);
        }
        if (lockingFile.exists()) {
            FileUtils.forceDelete(lockingFile);
        }
        if (fencingFile.exists()) {
            FileUtils.forceDelete(fencingFile);
        }
        for (int i = 0; i < 10000; i++) {
            byte[] bytes = BytesUtil.writeUtf8(String.valueOf(i));
            TestClosure closure = new TestClosure();
            this.kvStore.get(bytes, closure);
            assertArrayEquals((byte[]) closure.getData(), bytes);
        }
        TestClosure closure = new TestClosure();
        this.kvStore.getSequence(BytesUtil.writeUtf8("seq"), 100, closure);
        assertEquals(((Sequence) closure.getData()).getStartValue(), 100);
    }
}
