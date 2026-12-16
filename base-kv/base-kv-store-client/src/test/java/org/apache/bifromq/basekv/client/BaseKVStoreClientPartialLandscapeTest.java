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

package org.apache.bifromq.basekv.client;

import static org.apache.bifromq.basekv.RPCServerMetadataUtil.RPC_METADATA_STORE_ID;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.StringValue;
import io.reactivex.rxjava3.subjects.BehaviorSubject;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;
import org.apache.bifromq.basekv.metaservice.IBaseKVLandscapeObserver;
import org.apache.bifromq.basekv.metaservice.IBaseKVMetaService;
import org.apache.bifromq.basekv.proto.Boundary;
import org.apache.bifromq.basekv.proto.KVRangeDescriptor;
import org.apache.bifromq.basekv.proto.KVRangeId;
import org.apache.bifromq.basekv.proto.KVRangeStoreDescriptor;
import org.apache.bifromq.basekv.proto.State;
import org.apache.bifromq.basekv.raft.proto.RaftNodeStatus;
import org.apache.bifromq.basekv.store.proto.KVRangeRORequest;
import org.apache.bifromq.baserpc.client.IRPCClient;
import org.apache.bifromq.baserpc.client.RPCClientBuilder;
import org.apache.bifromq.baserpc.client.exception.ServerNotFoundException;
import org.testng.annotations.Test;

public class BaseKVStoreClientPartialLandscapeTest {
    private static final ByteString SPLIT = ByteString.copyFromUtf8("m");
    private static final ByteString END = ByteString.copyFromUtf8("z");
    private static final Boundary FIRST = Boundary.newBuilder().setEndKey(SPLIT).build();
    private static final Boundary SECOND = Boundary.newBuilder().setStartKey(SPLIT).setEndKey(END).build();
    private static final Boundary THIRD = Boundary.newBuilder().setStartKey(END).build();

    @Test
    public void updatesHealthyRangesWhenServerLeavesBeforeDescriptor() {
        var landscape = BehaviorSubject.createDefault(stores(1, true));
        var servers = BehaviorSubject.createDefault(servers("a", "b", "c"));
        var client = client(landscape, servers);
        try {
            assertRoutes(client, Set.of("a", "b", "c"), "1");
            servers.onNext(servers("a", "b"));
            landscape.onNext(stores(2, true));
            assertRoutes(client, Set.of("a", "b", "c"), "2");
        } finally {
            client.close();
        }
    }

    @Test
    public void updatesHealthyRangesWhenDescriptorArrivesBeforeServer() {
        var landscape = BehaviorSubject.createDefault(stores(1, false));
        var servers = BehaviorSubject.createDefault(servers("a", "b"));
        var client = client(landscape, servers);
        try {
            assertRoutes(client, Set.of("a", "b"), "1");
            landscape.onNext(stores(2, true));
            assertRoutes(client, Set.of("a", "b", "c"), "2");
        } finally {
            client.close();
        }
    }

    @Test
    public void keepsLeaderRangeRoutableWhenItsRpcServerDisappears() {
        var landscape = BehaviorSubject.createDefault(stores(1, true));
        var servers = BehaviorSubject.createDefault(servers("a", "b", "c"));
        var client = client(landscape, servers);
        try {
            assertRoutes(client, Set.of("a", "b", "c"), "1");
            servers.onNext(servers("a", "b"));
            landscape.onNext(stores(2, true));
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                var routes = client.latestEffectiveRouter();
                assertEquals(routes.get(FIRST).getFact(StringValue.class).orElseThrow().getValue(), "2");
                assertTrue(routes.containsKey(THIRD), "RPC loss must preserve the leader's range");
                var route = routes.get(THIRD);
                var request = KVRangeRORequest.newBuilder().setKvRangeId(route.id()).setVer(route.ver()).build();
                var error = expectThrows(CompletionException.class,
                    () -> client.query(route.leader(), request).join());
                assertTrue(error.getCause() instanceof ServerNotFoundException);
            });
        } finally {
            client.close();
        }
    }

    private static IBaseKVStoreClient client(BehaviorSubject<Map<String, KVRangeStoreDescriptor>> landscape,
                                             BehaviorSubject<Map<String, Map<String, String>>> servers) {
        var meta = mock(IBaseKVMetaService.class);
        var observer = mock(IBaseKVLandscapeObserver.class);
        when(meta.landscapeObserver("test")).thenReturn(observer);
        when(observer.landscape()).thenReturn(landscape);
        var rpc = mock(IRPCClient.class);
        when(rpc.serverList()).thenReturn(servers);
        when(rpc.createRequestPipeline(anyString(), anyString(), isNull(), anyMap(), any()))
            .thenReturn(mock(IRPCClient.IRequestPipeline.class));
        var builder = mock(RPCClientBuilder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(rpc);
        try (var factory = mockStatic(IRPCClient.class)) {
            factory.when(IRPCClient::newBuilder).thenReturn(builder);
            return new BaseKVStoreClientBuilder().clusterId("test").metaService(meta)
                .queryPipelinesPerStore(1).build();
        }
    }

    private static Map<String, Map<String, String>> servers(String... ids) {
        return Set.of(ids).stream().collect(Collectors.toMap(id -> "rpc-" + id, id -> Map.of(RPC_METADATA_STORE_ID, id)));
    }

    private static Map<String, KVRangeStoreDescriptor> stores(long hlc, boolean includeThird) {
        var a = store("a", 1, FIRST, hlc);
        var b = store("b", 2, SECOND, hlc);
        return includeThird ? Map.of("a", a, "b", b, "c", store("c", 3, THIRD, hlc)) : Map.of("a", a, "b", b);
    }

    private static KVRangeStoreDescriptor store(String id, long rangeId, Boundary boundary, long hlc) {
        return KVRangeStoreDescriptor.newBuilder().setId(id).addRanges(KVRangeDescriptor.newBuilder()
            .setId(KVRangeId.newBuilder().setId(rangeId).setEpoch(1)).setBoundary(boundary)
            .setState(State.StateType.Normal).setRole(RaftNodeStatus.Leader).setHlc(hlc)
            .setFact(Any.pack(StringValue.of(Long.toString(hlc))))).build();
    }

    private static void assertRoutes(IBaseKVStoreClient client, Set<String> leaders, String fact) {
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            var routes = client.latestEffectiveRouter().values();
            assertEquals(routes.stream().map(KVRangeSetting::leader).collect(Collectors.toSet()), leaders);
            for (var route : routes) {
                assertEquals(route.getFact(StringValue.class).orElseThrow().getValue(), fact);
            }
        });
    }
}
