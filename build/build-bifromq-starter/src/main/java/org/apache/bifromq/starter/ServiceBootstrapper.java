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

import com.google.inject.Inject;
import com.google.inject.Key;
import com.google.inject.name.Names;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.apache.bifromq.apiserver.IAPIServer;
import org.apache.bifromq.basekv.client.IBaseKVStoreClient;
import org.apache.bifromq.basekv.metaservice.IBaseKVMetaService;
import org.apache.bifromq.basekv.proto.KVRangeDescriptor;
import org.apache.bifromq.basekv.proto.KVRangeStoreDescriptor;
import org.apache.bifromq.basekv.raft.proto.RaftNodeStatus;
import org.apache.bifromq.basekv.raft.proto.RaftNodeSyncState;
import org.apache.bifromq.basekv.store.proto.ReplyCode;
import org.apache.bifromq.basekv.store.proto.TransferLeadershipRequest;
import org.apache.bifromq.baserpc.server.IRPCServer;
import org.apache.bifromq.baserpc.server.RPCServerBuilder;
import org.apache.bifromq.dist.server.IDistServer;
import org.apache.bifromq.dist.worker.IDistWorker;
import org.apache.bifromq.inbox.server.IInboxServer;
import org.apache.bifromq.inbox.store.IInboxStore;
import org.apache.bifromq.mqtt.IMQTTBroker;
import org.apache.bifromq.retain.server.IRetainServer;
import org.apache.bifromq.retain.store.IRetainStore;
import org.apache.bifromq.sessiondict.server.ISessionDictServer;
import org.apache.bifromq.starter.module.ServiceInjector;

@Slf4j
class ServiceBootstrapper {
    private final Optional<IAPIServer> apiServerOpt;
    private final Optional<IMQTTBroker> mqttBrokerOpt;

    private final Optional<IDistServer> distServerOpt;
    private final Optional<IDistWorker> distWorkerOpt;
    private final Optional<IInboxServer> inboxServerOpt;
    private final Optional<IInboxStore> inboxStoreOpt;
    private final Optional<IRetainServer> retainServerOpt;
    private final Optional<IRetainStore> retainStoreOpt;
    private final Optional<ISessionDictServer> sessionDictServerOpt;
    private final ServiceInjector serviceInjector;


    @Inject
    ServiceBootstrapper(Optional<IAPIServer> apiServerOpt,
                        Optional<IMQTTBroker> mqttBrokerOpt,
                        Optional<IDistServer> distServerOpt,
                        Optional<IDistWorker> distWorkerOpt,
                        Optional<IInboxServer> inboxServerOpt,
                        Optional<IInboxStore> inboxStoreOpt,
                        Optional<IRetainServer> retainServerOpt,
                        Optional<IRetainStore> retainStoreOpt,
                        Optional<ISessionDictServer> sessionDictServerOpt,
                        ServiceInjector serviceInjector) {
        this.apiServerOpt = apiServerOpt;
        this.mqttBrokerOpt = mqttBrokerOpt;
        this.distServerOpt = distServerOpt;
        this.distWorkerOpt = distWorkerOpt;
        this.inboxServerOpt = inboxServerOpt;
        this.inboxStoreOpt = inboxStoreOpt;
        this.retainServerOpt = retainServerOpt;
        this.retainStoreOpt = retainStoreOpt;
        this.sessionDictServerOpt = sessionDictServerOpt;
        this.serviceInjector = serviceInjector;
    }

    public BootstrappedServices bootstrap() {
        // If any of the services is present, we need to start the RPC server
        if (mqttBrokerOpt.isPresent()
            || distServerOpt.isPresent()
            || distWorkerOpt.isPresent()
            || inboxServerOpt.isPresent()
            || inboxStoreOpt.isPresent()
            || retainServerOpt.isPresent()
            || retainStoreOpt.isPresent()
            || sessionDictServerOpt.isPresent()) {
            return new BootstrappedServices(
                serviceInjector.getInstance(RPCServerBuilder.class).build(),
                apiServerOpt,
                mqttBrokerOpt,
                distServerOpt,
                distWorkerOpt,
                inboxServerOpt,
                inboxStoreOpt,
                retainServerOpt,
                retainStoreOpt,
                sessionDictServerOpt,
                serviceInjector);
        } else {
            return new BootstrappedServices(
                null,
                apiServerOpt,
                mqttBrokerOpt,
                distServerOpt,
                distWorkerOpt,
                inboxServerOpt,
                inboxStoreOpt,
                retainServerOpt,
                retainStoreOpt,
                sessionDictServerOpt,
                serviceInjector);
        }
    }


    static class BootstrappedServices {
        private final IRPCServer rpcServer;
        private final ServiceInjector serviceInjector;
        private final Optional<IAPIServer> apiServerOpt;
        private final Optional<IMQTTBroker> mqttBrokerOpt;

        private final Optional<IDistServer> distServerOpt;
        private final Optional<IDistWorker> distWorkerOpt;
        private final Optional<IInboxServer> inboxServerOpt;
        private final Optional<IInboxStore> inboxStoreOpt;
        private final Optional<IRetainServer> retainServerOpt;
        private final Optional<IRetainStore> retainStoreOpt;
        private final Optional<ISessionDictServer> sessionDictServerOpt;

        private BootstrappedServices(IRPCServer rpcServer,
                                     Optional<IAPIServer> apiServerOpt,
                                     Optional<IMQTTBroker> mqttBrokerOpt,
                                     Optional<IDistServer> distServerOpt,
                                     Optional<IDistWorker> distWorkerOpt,
                                     Optional<IInboxServer> inboxServerOpt,
                                     Optional<IInboxStore> inboxStoreOpt,
                                     Optional<IRetainServer> retainServerOpt,
                                     Optional<IRetainStore> retainStoreOpt,
                                     Optional<ISessionDictServer> sessionDictServerOpt,
                                     ServiceInjector serviceInjector) {
            this.rpcServer = rpcServer;
            this.serviceInjector = serviceInjector;
            this.apiServerOpt = apiServerOpt;
            this.mqttBrokerOpt = mqttBrokerOpt;
            this.distServerOpt = distServerOpt;
            this.distWorkerOpt = distWorkerOpt;
            this.inboxServerOpt = inboxServerOpt;
            this.inboxStoreOpt = inboxStoreOpt;
            this.retainServerOpt = retainServerOpt;
            this.retainStoreOpt = retainStoreOpt;
            this.sessionDictServerOpt = sessionDictServerOpt;
        }

        void start() {
            if (rpcServer != null) {
                log.info("Start RPC server");
                rpcServer.start();
            }
            apiServerOpt.ifPresent(IAPIServer::start);
            mqttBrokerOpt.ifPresent(IMQTTBroker::start);
        }

        void stop() {
            mqttBrokerOpt.ifPresent(IMQTTBroker::close);
            apiServerOpt.ifPresent(IAPIServer::close);
            if (rpcServer != null) {
                transferLocalLeadership();
                log.info("Stop RPC server");
                rpcServer.shutdown();
            }
            distServerOpt.ifPresent(IDistServer::close);
            distWorkerOpt.ifPresent(IDistWorker::close);
            inboxServerOpt.ifPresent(IInboxServer::close);
            inboxStoreOpt.ifPresent(IInboxStore::close);
            retainServerOpt.ifPresent(IRetainServer::close);
            retainStoreOpt.ifPresent(IRetainStore::close);
            sessionDictServerOpt.ifPresent(ISessionDictServer::close);
        }

        private void transferLocalLeadership() {
            List<CompletableFuture<Void>> transfers = new ArrayList<>();
            distWorkerOpt.ifPresent(worker -> transferLeadership("distWorkerClient", worker::id, transfers));
            inboxStoreOpt.ifPresent(store -> transferLeadership("inboxStoreClient", store::id, transfers));
            retainStoreOpt.ifPresent(store -> transferLeadership("retainStoreClient", store::id, transfers));
            CompletableFuture.allOf(transfers.toArray(CompletableFuture[]::new)).join();
        }

        private void transferLeadership(String clientName, Supplier<String> localStoreId,
                                        List<CompletableFuture<Void>> transfers) {
            try {
                String storeId = localStoreId.get();
                IBaseKVStoreClient client =
                    serviceInjector.getInstance(Key.get(IBaseKVStoreClient.class, Names.named(clientName)));
                var observer = serviceInjector.getInstance(IBaseKVMetaService.class)
                    .landscapeObserver(client.clusterId());
                Map<String, KVRangeStoreDescriptor> landscape;
                try {
                    // Fixed 300 ms landscape deadline; could be made configurable if valid snapshots miss it.
                    landscape = observer.landscape().firstElement().timeout(300, TimeUnit.MILLISECONDS)
                        .blockingGet(Map.of());
                } finally {
                    observer.stop();
                }
                KVRangeStoreDescriptor local = landscape.get(storeId);
                if (local == null) {
                    return;
                }
                for (KVRangeDescriptor range : local.getRangesList()) {
                    if (range.getRole() != RaftNodeStatus.Leader) {
                        continue;
                    }
                    range.getConfig().getVotersList().stream()
                        .filter(voter -> !voter.equals(storeId))
                        .filter(voter -> range.getSyncStateMap().get(voter) == RaftNodeSyncState.Replicating)
                        .filter(voter -> isReadyFollower(landscape.get(voter), range))
                        .findFirst()
                        .ifPresent(voter -> transfers.add(transferRange(client, storeId, range, voter)));
                }
            } catch (RuntimeException e) {
                log.warn("Unable to prepare leadership transfer for {}", clientName, e);
            }
        }

        private boolean isReadyFollower(KVRangeStoreDescriptor store, KVRangeDescriptor leader) {
            return store != null && store.getRangesList().stream().anyMatch(replica ->
                replica.getId().equals(leader.getId()) && replica.getVer() == leader.getVer()
                    && replica.getRole() == RaftNodeStatus.Follower && replica.getReadyForQuery());
        }

        private CompletableFuture<Void> transferRange(IBaseKVStoreClient client, String storeId,
                                                      KVRangeDescriptor range, String voter) {
            TransferLeadershipRequest request = TransferLeadershipRequest.newBuilder()
                .setReqId(System.nanoTime()).setVer(range.getVer()).setKvRangeId(range.getId())
                .setNewLeaderStore(voter).build();
            // Fixed 3 s transfer deadline; could be made configurable if caught-up voters need longer.
            return client.transferLeadership(storeId, request).orTimeout(3, TimeUnit.SECONDS)
                .handle((reply, error) -> {
                    if (error != null) {
                        log.warn("Leadership transfer failed for cluster {} range {} to {}",
                            client.clusterId(), range.getId(), voter, error);
                    } else if (reply.getCode() != ReplyCode.Ok) {
                        log.warn("Leadership transfer declined for cluster {} range {} to {}: {}",
                            client.clusterId(), range.getId(), voter, reply.getCode());
                    } else {
                        log.info("Transferred leadership for cluster {} range {} to {}",
                            client.clusterId(), range.getId(), voter);
                    }
                    return null;
                });
        }
    }
}
