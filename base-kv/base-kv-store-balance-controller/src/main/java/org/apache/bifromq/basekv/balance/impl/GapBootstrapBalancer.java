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

import static org.apache.bifromq.basekv.utils.BoundaryUtil.endKey;
import static org.apache.bifromq.basekv.utils.BoundaryUtil.startKey;
import static org.apache.bifromq.basekv.utils.BoundaryUtil.toBoundary;

import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.bifromq.basehlc.HLC;
import org.apache.bifromq.basekv.balance.AwaitBalance;
import org.apache.bifromq.basekv.balance.BalanceNow;
import org.apache.bifromq.basekv.balance.BalanceResult;
import org.apache.bifromq.basekv.balance.NoNeedBalance;
import org.apache.bifromq.basekv.balance.StoreBalancer;
import org.apache.bifromq.basekv.balance.command.BootstrapCommand;
import org.apache.bifromq.basekv.proto.Boundary;
import org.apache.bifromq.basekv.proto.KVRangeDescriptor;
import org.apache.bifromq.basekv.proto.KVRangeId;
import org.apache.bifromq.basekv.proto.KVRangeStoreDescriptor;
import org.apache.bifromq.basekv.raft.proto.RaftNodeStatus;
import org.apache.bifromq.basekv.utils.DescriptorUtil;
import org.apache.bifromq.basekv.utils.EffectiveEpoch;
import org.apache.bifromq.basekv.utils.KVRangeIdUtil;
import org.apache.bifromq.basekv.utils.RangeLeader;

/**
 * The GapBootstrapBalancer detects key ranges which are not covered by any leader in the effective
 * route and bootstraps a new range on the least loaded live store to fill the gap. A leaderless range
 * (e.g. after the store ids of two of its voters changed) otherwise makes the effective route invalid,
 * which in turn keeps all rule-based balancers from making progress.
 */
public final class GapBootstrapBalancer extends StoreBalancer {
    private static final Duration DEFAULT_GAP_PROBE_DELAY = Duration.ofSeconds(30);
    private final long probeDelayMillis;
    private final Supplier<Long> millisSource;
    private volatile PendingBootstrap pending;

    /**
     * Constructor of the balancer with 30 seconds of gap probe delay.
     *
     * @param clusterId    the id of the BaseKV cluster which the store belongs to
     * @param localStoreId the id of the store which the balancer is responsible for
     */
    public GapBootstrapBalancer(String clusterId, String localStoreId) {
        this(clusterId, localStoreId, DEFAULT_GAP_PROBE_DELAY);
    }

    /**
     * Constructor of the balancer.
     *
     * @param clusterId    the id of the BaseKV cluster which the store belongs to
     * @param localStoreId the id of the store which the balancer is responsible for
     * @param probeDelay   the duration a gap must persist before bootstrapping a range
     */
    public GapBootstrapBalancer(String clusterId, String localStoreId, Duration probeDelay) {
        this(clusterId, localStoreId, probeDelay, HLC.INST::getPhysical);
    }

    GapBootstrapBalancer(String clusterId, String localStoreId, Duration probeDelay, Supplier<Long> millisSource) {
        super(clusterId, localStoreId);
        this.probeDelayMillis = probeDelay.toMillis();
        this.millisSource = millisSource;
    }

    @Override
    public void update(Set<KVRangeStoreDescriptor> landscape) {
        Optional<EffectiveEpoch> effectiveEpoch = DescriptorUtil.getEffectiveEpoch(landscape);
        if (effectiveEpoch.isEmpty()) {
            // no range exists, the RangeBootstrapBalancer will bootstrap the first one
            pending = null;
            return;
        }
        Optional<Boundary> gap = findGap(effectiveEpoch.get().storeDescriptors());
        if (gap.isEmpty()) {
            pending = null;
            return;
        }
        String target = pickTarget(landscape);
        if (target == null) {
            pending = null;
            return;
        }
        PendingBootstrap current = pending;
        if (current != null && current.boundary().equals(gap.get()) && current.toStore().equals(target)) {
            // keep the original trigger time
            return;
        }
        pending = new PendingBootstrap(target, KVRangeIdUtil.next(effectiveEpoch.get().epoch()), gap.get(),
            millisSource.get() + probeDelayMillis);
    }

    @Override
    public BalanceResult balance() {
        PendingBootstrap current = pending;
        if (current == null) {
            return NoNeedBalance.INSTANCE;
        }
        long now = millisSource.get();
        if (now < current.triggerTime()) {
            return AwaitBalance.of(Duration.ofMillis(current.triggerTime() - now));
        }
        if (!current.toStore().equals(localStoreId)) {
            return NoNeedBalance.INSTANCE;
        }
        // re-arm with the same range id so a failed bootstrap is retried with the same command
        pending = new PendingBootstrap(current.toStore(), current.kvRangeId(), current.boundary(),
            now + probeDelayMillis);
        return BalanceNow.of(BootstrapCommand.builder()
            .toStore(localStoreId)
            .kvRangeId(current.kvRangeId())
            .boundary(current.boundary())
            .build());
    }

    private static Optional<Boundary> findGap(Set<KVRangeStoreDescriptor> storeDescriptors) {
        Map<KVRangeId, Map<String, KVRangeDescriptor>> rangeMap = new HashMap<>();
        for (KVRangeStoreDescriptor storeDescriptor : storeDescriptors) {
            for (KVRangeDescriptor rangeDescriptor : storeDescriptor.getRangesList()) {
                if (rangeDescriptor.getRole() == RaftNodeStatus.Leader) {
                    rangeMap.computeIfAbsent(rangeDescriptor.getId(), k -> new HashMap<>())
                        .put(storeDescriptor.getId(), rangeDescriptor);
                }
            }
        }
        NavigableMap<Boundary, RangeLeader> leaders = DescriptorUtil.getRangeLeaders(rangeMap);
        if (leaders.isEmpty()) {
            // no leader at all, leave it to the RangeBootstrapBalancer
            return Optional.empty();
        }
        ByteString prevEnd = null;
        boolean first = true;
        for (Boundary boundary : leaders.keySet()) {
            ByteString start = startKey(boundary);
            if (first) {
                first = false;
                if (start != null) {
                    return Optional.of(toBoundary(null, start));
                }
            } else if (!prevEnd.equals(start)) {
                return Optional.of(toBoundary(prevEnd, start));
            }
            prevEnd = endKey(boundary);
            if (prevEnd == null) {
                // a leader covers the keys up to the end
                return Optional.empty();
            }
        }
        return Optional.of(toBoundary(prevEnd, null));
    }

    private static String pickTarget(Set<KVRangeStoreDescriptor> landscape) {
        return landscape.stream()
            .min(Comparator.comparingInt(KVRangeStoreDescriptor::getRangesCount)
                .thenComparing(KVRangeStoreDescriptor::getId))
            .map(KVRangeStoreDescriptor::getId)
            .orElse(null);
    }

    private record PendingBootstrap(String toStore, KVRangeId kvRangeId, Boundary boundary, long triggerTime) {
    }
}
