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
package com.alipay.sofa.jraft.rhea.storage;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.alipay.sofa.jraft.entity.LocalFileMetaOutter.LocalFileMeta;
import com.alipay.sofa.jraft.rhea.errors.StorageException;
import com.alipay.sofa.jraft.rhea.metadata.Region;
import com.alipay.sofa.jraft.rhea.options.MemoryDBOptions;
import com.alipay.sofa.jraft.rhea.options.RocksDBOptions;
import com.alipay.sofa.jraft.rhea.util.concurrent.DistributedLock.Acquirer;
import com.alipay.sofa.jraft.rhea.util.concurrent.DistributedLock.Owner;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Restore a region over a replica that still has older data.
 *
 * @author Perfloop
 */
public class RegionSnapshotTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void memorySnapshotTest() throws Exception {
        checkMemorySnapshot(new Region());
    }

    @Test
    public void memoryRegionSnapshotTest() throws Exception {
        checkMemorySnapshot(new Region(1, new byte[] { 1 }, new byte[] { 3 }, null, null));
    }

    @Test
    public void memoryLastRegionSnapshotTest() throws Exception {
        checkMemorySnapshot(new Region(1, new byte[] { 1 }, null, null, null));
    }

    private void checkMemorySnapshot(final Region region) throws Exception {
        final MemoryRawKVStore store = new MemoryRawKVStore();
        assertTrue(store.init(new MemoryDBOptions()));
        try {
            checkSnapshot(store, region);
        } finally {
            store.shutdown();
        }
    }

    @Test
    public void rocksRegionSnapshotTest() throws Exception {
        checkRocksSnapshot(new Region(1, new byte[] { 1 }, new byte[] { 3 }, null, null));
    }

    @Test
    public void rocksLastRegionSnapshotTest() throws Exception {
        checkRocksSnapshot(new Region(1, new byte[] { 1 }, null, null, null));
    }

    private void checkRocksSnapshot(final Region region) throws Exception {
        final RocksRawKVStore store = new RocksRawKVStore("test");
        final RocksDBOptions opts = new RocksDBOptions();
        opts.setDbPath(this.folder.newFolder().getAbsolutePath());
        assertTrue(store.init(opts));
        try {
            checkSnapshot(store, region);
        } finally {
            store.shutdown();
        }
    }

    private void checkSnapshot(final BaseRawKVStore<?> store, final Region region) throws Exception {
        final byte[] staleFirst = { 1 };
        final byte[] staleSecond = { 1, 5 };
        final byte[] live = { 2 };
        final byte[] adjacent = region.getEndKey() == null ? new byte[] { 0 } : region.getEndKey();
        final String path = this.folder.newFolder().getAbsolutePath();
        // Empty default family must not prevent loading the sequence, lock and fencing token.
        store.getSequence(live, 10, null);
        assertTrue(lock(store, live, live, "owner").isSuccess());
        final LocalFileMeta meta = KVStoreAccessHelper.saveSnapshot(store, path, region).build();
        store.resetSequence(live, null);
        final Acquirer acquirer = new Acquirer("owner", 1000);
        acquirer.setFencingToken(1);
        store.releaseLockWith(live, acquirer, null);
        for (final byte[] key : new byte[][] { staleFirst, staleSecond, adjacent }) {
            store.put(key, key, null);
            store.getSequence(key, 5, null);
            assertTrue(lock(store, key, key, "old").isSuccess());
        }
        final TestClosure closure = new TestClosure();
        store.get(staleFirst, closure);
        assertArrayEquals(staleFirst, (byte[]) closure.getData());

        final Path missing = Paths.get(path, store instanceof RocksRawKVStore ? "fencing.sst" : "tailIndex");
        final Path moved = new File(this.folder.newFolder(), missing.getFileName().toString()).toPath();
        Files.move(missing, moved);
        try {
            KVStoreAccessHelper.loadSnapshot(store, path, meta, region);
            fail("expected load failure for incomplete snapshot");
        } catch (final StorageException | NoSuchFieldException expected) {
            // Incomplete snapshots must fail before mutating the store.
        }
        Files.move(moved, missing);
        store.get(staleFirst, closure);
        assertArrayEquals(staleFirst, (byte[]) closure.getData());
        store.getSequence(staleFirst, 0, closure);
        assertEquals(5, ((Sequence) closure.getData()).getStartValue());
        assertFalse(lock(store, staleFirst, staleFirst, "new").isSuccess());
        assertEquals(2, lock(store, new byte[] { 1, 9 }, staleFirst, "new").getFencingToken());

        KVStoreAccessHelper.loadSnapshot(store, path, meta, region);

        for (final byte[] stale : new byte[][] { staleFirst, staleSecond }) {
            store.get(stale, closure);
            assertNull(closure.getData());
            store.getSequence(stale, 0, closure);
            assertEquals(0, ((Sequence) closure.getData()).getStartValue());
            final Owner owner = lock(store, stale, stale, "new");
            assertTrue(owner.isSuccess());
            assertEquals(1, owner.getFencingToken());
        }
        store.get(live, closure);
        assertNull(closure.getData());
        store.getSequence(live, 0, closure);
        assertEquals(10, ((Sequence) closure.getData()).getStartValue());
        assertFalse(lock(store, live, live, "new").isSuccess());
        assertEquals(2, lock(store, new byte[] { 2, 0 }, live, "new").getFencingToken());
        if (region.getStartKey() != null) {
            assertAdjacentIntact(store, adjacent, 2);
            // Loading into an empty target region alongside populated adjacent keys must succeed.
            final BaseRawKVStore<?> emptyTarget = newStore(store);
            try {
                emptyTarget.put(adjacent, adjacent, null);
                emptyTarget.getSequence(adjacent, 5, null);
                assertTrue(lock(emptyTarget, adjacent, adjacent, "old").isSuccess());
                KVStoreAccessHelper.loadSnapshot(emptyTarget, path, meta, region);
                emptyTarget.getSequence(live, 0, closure);
                assertEquals(10, ((Sequence) closure.getData()).getStartValue());
                assertFalse(lock(emptyTarget, live, live, "new").isSuccess());
                assertAdjacentIntact(emptyTarget, adjacent, 2);
            } finally {
                emptyTarget.shutdown();
            }
        }
    }

    private BaseRawKVStore<?> newStore(final BaseRawKVStore<?> template) throws Exception {
        if (template instanceof RocksRawKVStore) {
            final RocksRawKVStore store = new RocksRawKVStore("empty");
            final RocksDBOptions opts = new RocksDBOptions();
            opts.setDbPath(this.folder.newFolder().getAbsolutePath());
            assertTrue(store.init(opts));
            return store;
        }
        final MemoryRawKVStore store = new MemoryRawKVStore();
        assertTrue(store.init(new MemoryDBOptions()));
        return store;
    }

    private void assertAdjacentIntact(final RawKVStore store, final byte[] adjacent, final long nextToken) {
        final TestClosure closure = new TestClosure();
        store.get(adjacent, closure);
        assertArrayEquals(adjacent, (byte[]) closure.getData());
        store.getSequence(adjacent, 0, closure);
        assertEquals(5, ((Sequence) closure.getData()).getStartValue());
        assertFalse(lock(store, adjacent, adjacent, "new").isSuccess());
        assertEquals(nextToken, lock(store, new byte[] { adjacent[0], 1 }, adjacent, "new").getFencingToken());
    }

    private Owner lock(final RawKVStore store, final byte[] key, final byte[] fencingKey, final String id) {
        final TestClosure closure = new TestClosure();
        store.tryLockWith(key, fencingKey, false, new Acquirer(id, 1000), closure);
        return (Owner) closure.getData();
    }
}
