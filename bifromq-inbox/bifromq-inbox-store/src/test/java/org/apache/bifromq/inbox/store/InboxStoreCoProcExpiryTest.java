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

package org.apache.bifromq.inbox.store;

import static org.apache.bifromq.basekv.utils.BoundaryUtil.FULL_BOUNDARY;
import static org.apache.bifromq.basekv.utils.BoundaryUtil.inRange;
import static org.apache.bifromq.plugin.settingprovider.Setting.RetainEnabled;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import org.apache.bifromq.basekv.proto.Boundary;
import org.apache.bifromq.basekv.proto.KVRangeId;
import org.apache.bifromq.basekv.proto.State;
import org.apache.bifromq.basekv.raft.proto.ClusterConfig;
import org.apache.bifromq.basekv.store.api.IKVIterator;
import org.apache.bifromq.basekv.store.api.IKVRangeRefreshableReader;
import org.apache.bifromq.basekv.store.api.IKVWriter;
import org.apache.bifromq.basekv.store.proto.ROCoProcInput;
import org.apache.bifromq.basekv.store.proto.RWCoProcInput;
import org.apache.bifromq.dist.client.IDistClient;
import org.apache.bifromq.dist.client.PubResult;
import org.apache.bifromq.inbox.client.IInboxClient;
import org.apache.bifromq.inbox.record.TenantInboxInstance;
import org.apache.bifromq.inbox.storage.proto.BatchAttachRequest;
import org.apache.bifromq.inbox.storage.proto.BatchCheckSubReply;
import org.apache.bifromq.inbox.storage.proto.BatchCheckSubRequest;
import org.apache.bifromq.inbox.storage.proto.BatchDetachReply;
import org.apache.bifromq.inbox.storage.proto.BatchDetachRequest;
import org.apache.bifromq.inbox.storage.proto.BatchExistRequest;
import org.apache.bifromq.inbox.storage.proto.BatchFetchInboxStateReply;
import org.apache.bifromq.inbox.storage.proto.BatchFetchInboxStateRequest;
import org.apache.bifromq.inbox.storage.proto.BatchSendLWTReply;
import org.apache.bifromq.inbox.storage.proto.BatchSendLWTRequest;
import org.apache.bifromq.inbox.storage.proto.BatchSubReply;
import org.apache.bifromq.inbox.storage.proto.BatchSubRequest;
import org.apache.bifromq.inbox.storage.proto.GCRequest;
import org.apache.bifromq.inbox.storage.proto.InboxServiceROCoProcInput;
import org.apache.bifromq.inbox.storage.proto.InboxServiceROCoProcOutput;
import org.apache.bifromq.inbox.storage.proto.InboxServiceRWCoProcInput;
import org.apache.bifromq.inbox.storage.proto.InboxServiceRWCoProcOutput;
import org.apache.bifromq.inbox.storage.proto.InboxVersion;
import org.apache.bifromq.inbox.storage.proto.LWT;
import org.apache.bifromq.inbox.store.delay.DelayTaskRunner;
import org.apache.bifromq.inbox.store.delay.ExpireInboxTask;
import org.apache.bifromq.inbox.store.delay.IDelayTaskRunner;
import org.apache.bifromq.inbox.store.delay.SendLWTTask;
import org.apache.bifromq.plugin.eventcollector.IEventCollector;
import org.apache.bifromq.plugin.resourcethrottler.IResourceThrottler;
import org.apache.bifromq.plugin.settingprovider.ISettingProvider;
import org.apache.bifromq.retain.client.IRetainClient;
import org.apache.bifromq.sessiondict.client.ISessionDictClient;
import org.apache.bifromq.type.ClientInfo;
import org.apache.bifromq.type.TopicFilterOption;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class InboxStoreCoProcExpiryTest {
    private static final String TENANT_ID = "tenant-expiry-test";
    private static final String INBOX_ID = "user/client-398";
    private static final ClientInfo CLIENT_INFO = ClientInfo.newBuilder().setTenantId(TENANT_ID).build();

    private InMemoryKVRange kvRange;
    private InboxStoreCoProc coProc;
    private IDelayTaskRunner<TenantInboxInstance> taskRunner;
    private long reqIdSeq;

    @BeforeMethod
    @SuppressWarnings("unchecked")
    public void setUp() {
        kvRange = new InMemoryKVRange();
        try (var runners = mockConstruction(DelayTaskRunner.class)) {
            coProc = createCoProc();
            taskRunner = runners.constructed().get(0);
        }
        reqIdSeq = 1L;
    }

    private InboxStoreCoProc createCoProc() {
        IDistClient distClient = mock(IDistClient.class);
        when(distClient.pub(anyLong(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(PubResult.OK));
        ISettingProvider settings = mock(ISettingProvider.class);
        when(settings.provide(RetainEnabled, TENANT_ID)).thenReturn(false);
        return new InboxStoreCoProc(
            "test-cluster",
            "test-store",
            KVRangeId.newBuilder().setEpoch(1).setId(1).build(),
            distClient,
            mock(IInboxClient.class),
            mock(IRetainClient.class),
            mock(ISessionDictClient.class),
            settings,
            mock(IEventCollector.class),
            mock(IResourceThrottler.class),
            () -> kvRange,
            Duration.ofSeconds(10),
            Duration.ofSeconds(60),
            100);
    }

    @AfterMethod
    public void tearDown() {
        if (coProc != null) {
            coProc.close();
        }
    }

    @Test
    public void attachAfterImmediateDetachInSameMillisecond() {
        long now = 1_700_000_000_000L;
        InboxVersion v1 = attach(100L, 300, now);
        assertEquals(v1.getIncarnation(), 100L);
        assertEquals(v1.getMod(), 0L);

        // Mirrors MQTTConnectHandler.expireInbox(): detach latest with expirySeconds=0 at timestamp T
        assertEquals(detachLatest(0, now), BatchDetachReply.Code.OK);

        // Re-attach at the exact same millisecond T must create a fresh incarnation with mod=0
        InboxVersion v2 = attach(200L, 300, now);
        assertEquals(v2.getIncarnation(), 200L);
        assertEquals(v2.getMod(), 0L);

        // Detach with explicit version and expirySeconds=0, then attach with expirySeconds=0 at same T
        assertEquals(detachVersion(v2, 0, now), BatchDetachReply.Code.OK);
        InboxVersion phantom = attach(300L, 0, now);
        assertEquals(phantom.getIncarnation(), 0L);
        assertEquals(phantom.getMod(), 0L);
    }

    @Test
    public void immediateDetachInSameMillisecondExpiresQueries() {
        long now = 1_700_000_000_000L;
        InboxVersion v1 = attach(100L, 300, now);
        assertEquals(sub(v1, "a/b", now), BatchSubReply.Code.OK);
        assertEquals(detachVersion(v1, 0, now), BatchDetachReply.Code.OK);

        assertFalse(exist(now));
        assertTrue(exist(0L));
        assertEquals(checkSub(v1.getIncarnation(), "a/b", now), BatchCheckSubReply.Code.NO_INBOX);
        assertEquals(fetchInboxState(now), BatchFetchInboxStateReply.Result.Code.EXPIRED);
    }

    @Test
    public void positiveExpiryBoundaryExactMillis() {
        long detachedAt = 1_700_000_000_000L;
        InboxVersion v1 = attach(100L, 300, detachedAt);
        assertEquals(sub(v1, "a/b", detachedAt), BatchSubReply.Code.OK);
        assertEquals(detachVersion(v1, 5, detachedAt), BatchDetachReply.Code.OK);

        long justBeforeExpiry = detachedAt + 4_999L;
        assertTrue(exist(justBeforeExpiry));
        assertEquals(checkSub(v1.getIncarnation(), "a/b", justBeforeExpiry), BatchCheckSubReply.Code.OK);
        assertEquals(fetchInboxState(justBeforeExpiry), BatchFetchInboxStateReply.Result.Code.OK);

        long exactExpiry = detachedAt + 5_000L;
        assertFalse(exist(exactExpiry));
        assertEquals(checkSub(v1.getIncarnation(), "a/b", exactExpiry), BatchCheckSubReply.Code.NO_INBOX);
        assertEquals(fetchInboxState(exactExpiry), BatchFetchInboxStateReply.Result.Code.EXPIRED);

        // Attach before expiry reuses incarnation and increments mod
        InboxVersion reused = attach(200L, 300, justBeforeExpiry);
        assertEquals(reused.getIncarnation(), 100L);
        assertEquals(reused.getMod(), 2L);

        // Detach again and attach at exact expiry timestamp creates fresh incarnation
        assertEquals(detachVersion(reused, 5, detachedAt), BatchDetachReply.Code.OK);
        InboxVersion fresh = attach(300L, 300, exactExpiry);
        assertEquals(fresh.getIncarnation(), 300L);
        assertEquals(fresh.getMod(), 0L);
    }

    @Test
    public void uintMaxNeverExpires() {
        long detachedAt = 1_700_000_000_000L;
        int uintMax = 0xFFFFFFFF;
        InboxVersion v1 = attach(100L, uintMax, detachedAt);
        assertEquals(sub(v1, "a/b", detachedAt), BatchSubReply.Code.OK);
        assertEquals(detachVersion(v1, uintMax, detachedAt), BatchDetachReply.Code.OK);
        verify(taskRunner, never()).schedule(any(), any());

        long farFuture = detachedAt + 1_000_000_000_000L;
        assertTrue(exist(farFuture));
        assertEquals(checkSub(v1.getIncarnation(), "a/b", farFuture), BatchCheckSubReply.Code.OK);
        assertEquals(fetchInboxState(farFuture), BatchFetchInboxStateReply.Result.Code.OK);

        InboxVersion reused = attach(200L, 300, farFuture);
        assertEquals(reused.getIncarnation(), 100L);
        assertEquals(reused.getMod(), 2L);
    }

    @Test
    public void unsignedExpirySecondsAndLargeTimestampDoNotOverflow() {
        long detachedAt = 1_700_000_000_000L;
        int highBitExpiry = 0x80000000;
        InboxVersion v1 = attach(100L, highBitExpiry, detachedAt);
        assertEquals(detachVersion(v1, highBitExpiry, detachedAt), BatchDetachReply.Code.OK);

        long expiryMillis = Integer.toUnsignedLong(highBitExpiry) * 1000L;
        assertTrue(exist(detachedAt + 10_000L));
        assertEquals(fetchInboxState(detachedAt + 10_000L), BatchFetchInboxStateReply.Result.Code.OK);
        assertFalse(exist(detachedAt + expiryMillis));

        // Large detachedAt near Long.MAX_VALUE must not overflow
        long nearMax = Long.MAX_VALUE - 500L;
        InboxVersion v2 = attach(200L, 10, nearMax);
        assertEquals(detachVersion(v2, 10, nearMax), BatchDetachReply.Code.OK);
        assertTrue(exist(Long.MAX_VALUE));
    }

    @Test
    public void detachSchedulesUnsignedExpiry() {
        long now = 1_700_000_000_000L;
        InboxVersion version = attach(100L, 0x80000000, now);
        assertEquals(detachVersion(version, 0x80000000, now), BatchDetachReply.Code.OK);

        ArgumentCaptor<ExpireInboxTask> expiry = ArgumentCaptor.forClass(ExpireInboxTask.class);
        verify(taskRunner).schedule(any(), expiry.capture());
        assertEquals(expiry.getValue().getDelay(), Duration.ofSeconds(0x80000000L));
    }

    @Test
    public void willDelayIsCappedByUnsignedExpiry() {
        long now = 1_700_000_000_000L;
        LWT will = LWT.newBuilder().setTopic("will").setDelaySeconds(0xFFFFFFFE).build();
        InboxVersion version = attach(100L, 0x80000000, now, will);
        assertEquals(detachVersion(version, 0x80000000, now), BatchDetachReply.Code.OK);

        ArgumentCaptor<SendLWTTask> send = ArgumentCaptor.forClass(SendLWTTask.class);
        verify(taskRunner).schedule(any(), send.capture());
        // The scheduler adds less than one second of jitter.
        assertEquals(send.getValue().getDelay().toSeconds(), 0x80000000L);
    }

    @Test
    public void sendingWillSchedulesRemainingUnsignedExpiry() {
        long now = 1_700_000_000_000L;
        LWT will = LWT.newBuilder().setTopic("will").setDelaySeconds(5).build();
        InboxVersion version = attach(100L, 0x80000000, now, will);
        assertEquals(detachVersion(version, 0x80000000, now), BatchDetachReply.Code.OK);
        ArgumentCaptor<SendLWTTask> send = ArgumentCaptor.forClass(SendLWTTask.class);
        verify(taskRunner).schedule(any(), send.capture());
        assertEquals(send.getValue().getDelay().toSeconds(), 5L);

        BatchSendLWTRequest.Params.Builder params = BatchSendLWTRequest.Params.newBuilder()
            .setTenantId(TENANT_ID)
            .setInboxId(INBOX_ID)
            .setVersion(version.toBuilder().setMod(version.getMod() + 1))
            .setNow(now + 5_000L);
        BatchSendLWTReply reply = query(InboxServiceROCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchSendLWT(BatchSendLWTRequest.newBuilder().addParams(params))
            .build()).getBatchSendLWT();
        assertEquals(reply.getCode(0), BatchSendLWTReply.Code.OK);

        ArgumentCaptor<ExpireInboxTask> expiry = ArgumentCaptor.forClass(ExpireInboxTask.class);
        verify(taskRunner).schedule(any(), expiry.capture());
        assertEquals(expiry.getValue().getDelay().toSeconds(), 0x80000000L - 5);
    }

    @Test
    public void gcHonorsUnsignedExpiryAndGracePeriod() {
        long now = 1_700_000_000_000L;
        InboxVersion version = attach(100L, 0x80000000, now);
        assertEquals(detachVersion(version, 0x80000000, now), BatchDetachReply.Code.OK);

        long expiry = now + 0x80000000L * 1000L;
        assertEquals(gcRemovals(expiry + 4_999L), 0);
        assertEquals(gcRemovals(expiry + 5_000L), 1);
    }

    private int gcRemovals(long now) {
        return query(InboxServiceROCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setGc(GCRequest.newBuilder().setNow(now).setScanQuota(1))
            .build()).getGc().getRemoveSuccess();
    }

    private InboxVersion attach(long incarnation, int expirySeconds, long now) {
        return attach(incarnation, expirySeconds, now, null);
    }

    private InboxVersion attach(long incarnation, int expirySeconds, long now, LWT will) {
        BatchAttachRequest.Params.Builder params = BatchAttachRequest.Params.newBuilder()
            .setInboxId(INBOX_ID)
            .setIncarnation(incarnation)
            .setExpirySeconds(expirySeconds)
            .setLimit(100)
            .setClient(CLIENT_INFO)
            .setNow(now);
        if (will != null) {
            params.setLwt(will);
        }
        BatchAttachRequest req = BatchAttachRequest.newBuilder().addParams(params).build();
        InboxServiceRWCoProcOutput out = mutate(InboxServiceRWCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchAttach(req)
            .build());
        return out.getBatchAttach().getVersion(0);
    }

    private BatchDetachReply.Code detachLatest(int expirySeconds, long now) {
        BatchDetachRequest req = BatchDetachRequest.newBuilder()
            .addParams(BatchDetachRequest.Params.newBuilder()
                .setTenantId(TENANT_ID)
                .setInboxId(INBOX_ID)
                .setExpirySeconds(expirySeconds)
                .setDiscardLWT(true)
                .setNow(now)
                .build())
            .build();
        InboxServiceRWCoProcOutput out = mutate(InboxServiceRWCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchDetach(req)
            .build());
        return out.getBatchDetach().getCode(0);
    }

    private BatchDetachReply.Code detachVersion(InboxVersion version, int expirySeconds, long now) {
        BatchDetachRequest req = BatchDetachRequest.newBuilder()
            .addParams(BatchDetachRequest.Params.newBuilder()
                .setTenantId(TENANT_ID)
                .setInboxId(INBOX_ID)
                .setVersion(version)
                .setExpirySeconds(expirySeconds)
                .setNow(now)
                .build())
            .build();
        InboxServiceRWCoProcOutput out = mutate(InboxServiceRWCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchDetach(req)
            .build());
        return out.getBatchDetach().getCode(0);
    }

    private BatchSubReply.Code sub(InboxVersion version, String topicFilter, long now) {
        BatchSubRequest req = BatchSubRequest.newBuilder()
            .addParams(BatchSubRequest.Params.newBuilder()
                .setTenantId(TENANT_ID)
                .setInboxId(INBOX_ID)
                .setVersion(version)
                .setTopicFilter(topicFilter)
                .setOption(TopicFilterOption.getDefaultInstance())
                .setMaxTopicFilters(10)
                .setNow(now)
                .build())
            .build();
        InboxServiceRWCoProcOutput out = mutate(InboxServiceRWCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchSub(req)
            .build());
        return out.getBatchSub().getCode(0);
    }

    private boolean exist(long now) {
        BatchExistRequest req = BatchExistRequest.newBuilder()
            .addParams(BatchExistRequest.Params.newBuilder()
                .setTenantId(TENANT_ID)
                .setInboxId(INBOX_ID)
                .setNow(now)
                .build())
            .build();
        InboxServiceROCoProcOutput out = query(InboxServiceROCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchExist(req)
            .build());
        return out.getBatchExist().getExist(0);
    }

    private BatchCheckSubReply.Code checkSub(long incarnation, String topicFilter, long now) {
        BatchCheckSubRequest req = BatchCheckSubRequest.newBuilder()
            .setNow(now)
            .addParams(BatchCheckSubRequest.Params.newBuilder()
                .setTenantId(TENANT_ID)
                .setInboxId(INBOX_ID)
                .setIncarnation(incarnation)
                .setTopicFilter(topicFilter)
                .build())
            .build();
        InboxServiceROCoProcOutput out = query(InboxServiceROCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setBatchCheckSub(req)
            .build());
        return out.getBatchCheckSub().getCode(0);
    }

    private BatchFetchInboxStateReply.Result.Code fetchInboxState(long now) {
        BatchFetchInboxStateRequest req = BatchFetchInboxStateRequest.newBuilder()
            .addParams(BatchFetchInboxStateRequest.Params.newBuilder()
                .setTenantId(TENANT_ID)
                .setInboxId(INBOX_ID)
                .setNow(now)
                .build())
            .build();
        InboxServiceROCoProcOutput out = query(InboxServiceROCoProcInput.newBuilder()
            .setReqId(reqIdSeq++)
            .setFetchInboxState(req)
            .build());
        return out.getFetchInboxState().getResult(0).getCode();
    }

    private InboxServiceRWCoProcOutput mutate(InboxServiceRWCoProcInput input) {
        return coProc.mutate(RWCoProcInput.newBuilder().setInboxService(input).build(), kvRange, kvRange, true)
            .get()
            .output()
            .getInboxService();
    }

    private InboxServiceROCoProcOutput query(InboxServiceROCoProcInput input) {
        return coProc.query(ROCoProcInput.newBuilder().setInboxService(input).build(), kvRange)
            .join()
            .getInboxService();
    }

    private static final class InMemoryKVRange implements IKVRangeRefreshableReader, IKVWriter {
        private static final Comparator<ByteString> KEY_CMP = ByteString.unsignedLexicographicalComparator();
        private final NavigableMap<ByteString, ByteString> data = new TreeMap<>(KEY_CMP);

        @Override
        public long version() {
            return 0;
        }

        @Override
        public State state() {
            return State.newBuilder().setType(State.StateType.Normal).build();
        }

        @Override
        public long lastAppliedIndex() {
            return 0;
        }

        @Override
        public Boundary boundary() {
            return FULL_BOUNDARY;
        }

        @Override
        public ClusterConfig clusterConfig() {
            return ClusterConfig.getDefaultInstance();
        }

        @Override
        public long size(Boundary boundary) {
            return 0;
        }

        @Override
        public boolean exist(ByteString key) {
            return data.containsKey(key);
        }

        @Override
        public Optional<ByteString> get(ByteString key) {
            return Optional.ofNullable(data.get(key));
        }

        @Override
        public IKVIterator iterator() {
            return iterator(FULL_BOUNDARY);
        }

        @Override
        public IKVIterator iterator(Boundary boundary) {
            List<Map.Entry<ByteString, ByteString>> entries = new ArrayList<>();
            for (Map.Entry<ByteString, ByteString> entry : data.entrySet()) {
                if (inRange(entry.getKey(), boundary)) {
                    entries.add(entry);
                }
            }
            return new InMemoryIterator(entries);
        }

        @Override
        public void refresh() {
        }

        @Override
        public void close() {
        }

        @Override
        public void delete(ByteString key) {
            data.remove(key);
        }

        @Override
        public void clear(Boundary boundary) {
            data.keySet().removeIf(k -> inRange(k, boundary));
        }

        @Override
        public void insert(ByteString key, ByteString value) {
            data.put(key, value);
        }

        @Override
        public void put(ByteString key, ByteString value) {
            data.put(key, value);
        }
    }

    private static final class InMemoryIterator implements IKVIterator {
        private static final Comparator<ByteString> KEY_CMP = ByteString.unsignedLexicographicalComparator();
        private final List<Map.Entry<ByteString, ByteString>> entries;
        private int idx = -1;

        private InMemoryIterator(List<Map.Entry<ByteString, ByteString>> entries) {
            this.entries = entries;
        }

        @Override
        public ByteString key() {
            return entries.get(idx).getKey();
        }

        @Override
        public ByteString value() {
            return entries.get(idx).getValue();
        }

        @Override
        public boolean isValid() {
            return idx >= 0 && idx < entries.size();
        }

        @Override
        public void next() {
            idx++;
        }

        @Override
        public void prev() {
            idx--;
        }

        @Override
        public void seekToFirst() {
            idx = 0;
        }

        @Override
        public void seekToLast() {
            idx = entries.isEmpty() ? -1 : entries.size() - 1;
        }

        @Override
        public void seek(ByteString target) {
            int i = 0;
            while (i < entries.size() && KEY_CMP.compare(entries.get(i).getKey(), target) < 0) {
                i++;
            }
            idx = i;
        }

        @Override
        public void seekForPrev(ByteString target) {
            int i = entries.size() - 1;
            while (i >= 0 && KEY_CMP.compare(entries.get(i).getKey(), target) > 0) {
                i--;
            }
            idx = i;
        }

        @Override
        public void close() {
        }
    }
}
