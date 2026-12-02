/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.bifromq.basekv.balance.impl;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.bifromq.basekv.balance.BalanceNow;
import org.apache.bifromq.basekv.balance.BalanceResult;
import org.apache.bifromq.basekv.balance.BalanceResultType;
import org.apache.bifromq.basekv.balance.command.BootstrapCommand;
import org.apache.bifromq.basekv.proto.Boundary;
import org.apache.bifromq.basekv.proto.KVRangeDescriptor;
import org.apache.bifromq.basekv.proto.KVRangeId;
import org.apache.bifromq.basekv.proto.KVRangeStoreDescriptor;
import org.apache.bifromq.basekv.proto.State;
import org.apache.bifromq.basekv.raft.proto.ClusterConfig;
import org.apache.bifromq.basekv.raft.proto.RaftNodeStatus;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GapBootstrapBalancerTest {
    private static final String STORE1 = "store1";
    private static final String STORE2 = "store2";
    private static final String STORE3 = "store3";
    private Supplier<Long> mockTimeSource;
    private GapBootstrapBalancer balancer;

    @BeforeMethod
    public void setUp() {
        mockTimeSource = mock(Supplier.class);
        when(mockTimeSource.get()).thenReturn(1000L);
    }

    @Test
    public void noGapWhenRouteComplete() {
        balancer = new GapBootstrapBalancer("cluster", STORE1, Duration.ofSeconds(30), mockTimeSource);
        KVRangeDescriptor full = leaderRange(1, 1, null, null);
        balancer.update(Set.of(store(STORE1, full)));
        when(mockTimeSource.get()).thenReturn(1000L + 60_000);
        assertSame(balancer.balance().type(), BalanceResultType.NoNeedBalance);
    }

    @Test
    public void noGapWhenLeadingAndTrailingRangesMeet() {
        balancer = new GapBootstrapBalancer("cluster", STORE1, Duration.ofSeconds(30), mockTimeSource);
        KVRangeDescriptor left = leaderRange(1, 1, null, "b");
        KVRangeDescriptor right = leaderRange(1, 2, "b", null);
        balancer.update(Set.of(store(STORE1, left, right)));
        when(mockTimeSource.get()).thenReturn(1000L + 60_000);
        assertSame(balancer.balance().type(), BalanceResultType.NoNeedBalance);
    }

    @Test
    public void bootstrapsMiddleGapOnLeastLoadedStore() {
        KVRangeDescriptor left = leaderRange(1, 1, null, "b");
        KVRangeDescriptor right = leaderRange(1, 2, "c", null);
        Set<KVRangeStoreDescriptor> landscape = Set.of(
            store(STORE1, left), store(STORE2, right), store(STORE3));
        balancer = new GapBootstrapBalancer("cluster", STORE3, Duration.ofSeconds(30), mockTimeSource);
        balancer.update(landscape);

        // not triggered before the probe delay
        when(mockTimeSource.get()).thenReturn(1000L + 29_000);
        assertSame(balancer.balance().type(), BalanceResultType.AwaitBalance);

        when(mockTimeSource.get()).thenReturn(1000L + 31_000);
        BalanceResult result = balancer.balance();
        assertSame(result.type(), BalanceResultType.BalanceNow);
        BootstrapCommand command = (BootstrapCommand) ((BalanceNow<?>) result).command;
        assertEquals(command.getToStore(), STORE3);
        assertEquals(command.getBoundary(), Boundary.newBuilder()
            .setStartKey(ByteString.copyFromUtf8("b"))
            .setEndKey(ByteString.copyFromUtf8("c"))
            .build());
        assertEquals(command.getKvRangeId().getEpoch(), 1L);
    }

    @Test
    public void nonTargetStoreDoesNotBootstrap() {
        KVRangeDescriptor left = leaderRange(1, 1, null, "b");
        KVRangeDescriptor right = leaderRange(1, 2, "c", null);
        Set<KVRangeStoreDescriptor> landscape = Set.of(
            store(STORE1, left), store(STORE2, right), store(STORE3));
        balancer = new GapBootstrapBalancer("cluster", STORE1, Duration.ofSeconds(30), mockTimeSource);
        balancer.update(landscape);
        when(mockTimeSource.get()).thenReturn(1000L + 60_000);
        assertSame(balancer.balance().type(), BalanceResultType.NoNeedBalance);
    }

    @Test
    public void bootstrapsLeadingGap() {
        KVRangeDescriptor right = leaderRange(1, 1, "b", null);
        Set<KVRangeStoreDescriptor> landscape = Set.of(store(STORE1, right), store(STORE2));
        balancer = new GapBootstrapBalancer("cluster", STORE2, Duration.ofSeconds(30), mockTimeSource);
        balancer.update(landscape);
        when(mockTimeSource.get()).thenReturn(1000L + 31_000);
        BalanceResult result = balancer.balance();
        assertSame(result.type(), BalanceResultType.BalanceNow);
        BootstrapCommand command = (BootstrapCommand) ((BalanceNow<?>) result).command;
        assertFalse(command.getBoundary().hasStartKey());
        assertEquals(command.getBoundary().getEndKey(), ByteString.copyFromUtf8("b"));
    }

    @Test
    public void bootstrapsTrailingGap() {
        KVRangeDescriptor left = leaderRange(1, 1, null, "b");
        Set<KVRangeStoreDescriptor> landscape = Set.of(store(STORE1, left), store(STORE2));
        balancer = new GapBootstrapBalancer("cluster", STORE2, Duration.ofSeconds(30), mockTimeSource);
        balancer.update(landscape);
        when(mockTimeSource.get()).thenReturn(1000L + 31_000);
        BalanceResult result = balancer.balance();
        assertSame(result.type(), BalanceResultType.BalanceNow);
        BootstrapCommand command = (BootstrapCommand) ((BalanceNow<?>) result).command;
        assertEquals(command.getBoundary().getStartKey(), ByteString.copyFromUtf8("b"));
        assertFalse(command.getBoundary().hasEndKey());
    }

    @Test
    public void noBootstrapWithoutLeaders() {
        balancer = new GapBootstrapBalancer("cluster", STORE1, Duration.ofSeconds(30), mockTimeSource);
        balancer.update(Set.of(store(STORE1)));
        when(mockTimeSource.get()).thenReturn(1000L + 60_000);
        assertSame(balancer.balance().type(), BalanceResultType.NoNeedBalance);
    }

    private KVRangeDescriptor leaderRange(long epoch, long id, String start, String end) {
        Boundary.Builder boundary = Boundary.newBuilder();
        if (start != null) {
            boundary.setStartKey(ByteString.copyFromUtf8(start));
        }
        if (end != null) {
            boundary.setEndKey(ByteString.copyFromUtf8(end));
        }
        return KVRangeDescriptor.newBuilder()
            .setId(KVRangeId.newBuilder().setEpoch(epoch).setId(id).build())
            .setVer(1)
            .setRole(RaftNodeStatus.Leader)
            .setState(State.StateType.Normal)
            .setBoundary(boundary.build())
            .setConfig(ClusterConfig.newBuilder().addVoters(STORE1).build())
            .build();
    }

    private KVRangeStoreDescriptor store(String storeId, KVRangeDescriptor... ranges) {
        return KVRangeStoreDescriptor.newBuilder()
            .setId(storeId)
            .addAllRanges(java.util.Arrays.asList(ranges))
            .build();
    }
}
