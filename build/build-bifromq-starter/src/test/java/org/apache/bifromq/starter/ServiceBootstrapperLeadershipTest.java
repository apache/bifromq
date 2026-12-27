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

package org.apache.bifromq.starter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;

import com.google.inject.Key;
import com.google.inject.name.Names;
import io.reactivex.rxjava3.core.Observable;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.bifromq.basekv.client.IBaseKVStoreClient;
import org.apache.bifromq.basekv.metaservice.IBaseKVLandscapeObserver;
import org.apache.bifromq.basekv.metaservice.IBaseKVMetaService;
import org.apache.bifromq.basekv.proto.KVRangeDescriptor;
import org.apache.bifromq.basekv.proto.KVRangeId;
import org.apache.bifromq.basekv.proto.KVRangeStoreDescriptor;
import org.apache.bifromq.basekv.raft.proto.ClusterConfig;
import org.apache.bifromq.basekv.raft.proto.RaftNodeStatus;
import org.apache.bifromq.basekv.raft.proto.RaftNodeSyncState;
import org.apache.bifromq.basekv.store.proto.ReplyCode;
import org.apache.bifromq.basekv.store.proto.TransferLeadershipReply;
import org.apache.bifromq.baserpc.server.IRPCServer;
import org.apache.bifromq.baserpc.server.RPCServerBuilder;
import org.apache.bifromq.inbox.store.IInboxStore;
import org.apache.bifromq.starter.module.ServiceInjector;
import org.testng.annotations.Test;

public class ServiceBootstrapperLeadershipTest {
    private static final KVRangeId RANGE = KVRangeId.newBuilder().setEpoch(1).setId(2).build();

    @Test
    public void transfersLocalLeaderToCaughtUpVoterBeforeRpcShutdown() {
        var reply = TransferLeadershipReply.newBuilder().setCode(ReplyCode.Ok).build();
        var fixture = new Fixture(CompletableFuture.completedFuture(reply));
        fixture.services.stop();
        fixture.verifyShutdownOrder();
    }

    @Test(timeOut = 8000)
    public void transferTimeoutStillShutsDownRpcAndStore() {
        var pending = new CompletableFuture<TransferLeadershipReply>();
        var fixture = new Fixture(pending);
        doAnswer(call -> {
            assertTrue(pending.isCompletedExceptionally());
            return null;
        }).when(fixture.rpc).shutdown();
        fixture.services.stop();
        fixture.verifyShutdownOrder();
    }

    private static class Fixture {
        final IRPCServer rpc = mock(IRPCServer.class);
        final IInboxStore inbox = mock(IInboxStore.class);
        final IBaseKVStoreClient client = mock(IBaseKVStoreClient.class);
        final ServiceBootstrapper.BootstrappedServices services;

        Fixture(CompletableFuture<TransferLeadershipReply> transfer) {
            var injector = mock(ServiceInjector.class);
            var rpcBuilder = mock(RPCServerBuilder.class);
            when(injector.getInstance(RPCServerBuilder.class)).thenReturn(rpcBuilder);
            when(rpcBuilder.build()).thenReturn(rpc);
            when(inbox.id()).thenReturn("local");
            when(injector.getInstance(Key.get(IBaseKVStoreClient.class, Names.named("inboxStoreClient"))))
                .thenReturn(client);
            when(client.clusterId()).thenReturn("inbox.store");
            var meta = mock(IBaseKVMetaService.class);
            var observer = mock(IBaseKVLandscapeObserver.class);
            when(injector.getInstance(IBaseKVMetaService.class)).thenReturn(meta);
            when(meta.landscapeObserver("inbox.store")).thenReturn(observer);
            var config = ClusterConfig.newBuilder().addVoters("local").addVoters("lagging").addVoters("ready");
            var range = KVRangeDescriptor.newBuilder().setId(RANGE).setVer(4).setConfig(config);
            var leader = range.clone().setRole(RaftNodeStatus.Leader)
                .putSyncState("lagging", RaftNodeSyncState.Probing)
                .putSyncState("ready", RaftNodeSyncState.Replicating).build();
            var follower = range.setRole(RaftNodeStatus.Follower).setReadyForQuery(true).build();
            when(observer.landscape()).thenReturn(Observable.just(Map.of(
                "local", store("local", leader), "lagging", store("lagging", follower),
                "ready", store("ready", follower))));
            when(client.transferLeadership(eq("local"), any())).thenReturn(transfer);
            services = new ServiceBootstrapper(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.of(inbox), Optional.empty(), Optional.empty(), Optional.empty(),
                injector).bootstrap();
        }

        void verifyShutdownOrder() {
            var order = inOrder(client, rpc, inbox);
            order.verify(client).transferLeadership(eq("local"), argThat(request ->
                request.getKvRangeId().equals(RANGE) && request.getVer() == 4
                    && request.getNewLeaderStore().equals("ready")));
            order.verify(rpc).shutdown();
            order.verify(inbox).close();
        }
    }

    private static KVRangeStoreDescriptor store(String storeId, KVRangeDescriptor range) {
        return KVRangeStoreDescriptor.newBuilder().setId(storeId).addRanges(range).build();
    }
}
