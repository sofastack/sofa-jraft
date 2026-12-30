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
package com.alipay.sofa.jraft.storage.snapshot.remote;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.runners.MockitoJUnitRunner;

import com.alipay.sofa.jraft.core.TimerManager;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.option.SnapshotCopierOptions;
import com.alipay.sofa.jraft.rpc.RaftClientService;
import com.alipay.sofa.jraft.util.Endpoint;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(value = MockitoJUnitRunner.class)
public class RemoteFileCopierTest {
    private static final String GROUP_ID = "group001";
    private RemoteFileCopier    copier;
    @Mock
    private RaftClientService   rpcService;
    private TimerManager        timerManager;

    @Before
    public void setup() {
        this.timerManager = new TimerManager(5);
        copier = new RemoteFileCopier();
    }

    @Test
    public void testInit() {
        Mockito.when(rpcService.connect(new Endpoint("localhost", 8081))).thenReturn(true);
        assertTrue(copier.init("remote://localhost:8081/999", null, new SnapshotCopierOptions(GROUP_ID, rpcService,
            timerManager, new RaftOptions(), new NodeOptions())));
        assertEquals(999, copier.getReaderId());
        Assert.assertEquals("localhost", copier.getEndpoint().getIp());
        Assert.assertEquals(8081, copier.getEndpoint().getPort());
    }

    @Test
    public void testInitFail() {
        Mockito.when(rpcService.connect(new Endpoint("localhost", 8081))).thenReturn(false);
        assertFalse(copier.init("remote://localhost:8081/999", null, new SnapshotCopierOptions(GROUP_ID, rpcService,
            timerManager, new RaftOptions(), new NodeOptions())));
    }

    @Test
    public void testInitWithIPv4() {
        assertInitWithAddress("127.0.0.1");
    }

    @Test
    public void testInitWithIPv6Loopback() {
        assertInitWithAddress("[::1]");
    }

    @Test
    public void testInitWithIPv6() {
        assertInitWithAddress("[2001:db8::1]");
        assertInitWithAddress("[2001:db8:0:0:0:0:0:1]");
    }

    @Test
    public void testInitWithIPv6NumericSegment() {
        assertInitWithAddress("[2001:4860::1]");
    }

    @Test
    public void testInitWithInvalidEndpoint() {
        final String[] endpoints = { "[2001:db8::1]", "[2001:db8::1]:", "[2001:db8::1]:invalid", "[2001:db8::gg]:8081",
                "2001:4860::1:8081", "[2001:db8::1]:8081:0" };
        for (final String endpoint : endpoints) {
            assertFalse(endpoint, copier.init("remote://" + endpoint + "/999", null, new SnapshotCopierOptions(
                GROUP_ID, rpcService, timerManager, new RaftOptions(), new NodeOptions())));
        }
        Mockito.verifyZeroInteractions(rpcService);
    }

    private void assertInitWithAddress(final String address) {
        final Endpoint endpoint = new Endpoint(address, 8081);
        Mockito.when(rpcService.connect(endpoint)).thenReturn(true);
        assertTrue(address, copier.init("remote://" + endpoint + "/999", null, new SnapshotCopierOptions(GROUP_ID,
            rpcService, timerManager, new RaftOptions(), new NodeOptions())));
        assertEquals(999, copier.getReaderId());
        assertEquals(endpoint, copier.getEndpoint());
        Mockito.verify(rpcService).connect(endpoint);
    }
}
