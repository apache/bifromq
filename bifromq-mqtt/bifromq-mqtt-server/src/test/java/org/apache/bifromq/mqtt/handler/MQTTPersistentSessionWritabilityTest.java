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

package org.apache.bifromq.mqtt.handler;

import static org.apache.bifromq.mqtt.handler.MQTTSessionIdUtil.userSessionId;
import static org.apache.bifromq.plugin.resourcethrottler.TenantResourceType.TotalPersistentSessions;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.traffic.ChannelTrafficShapingHandler;
import io.netty.util.ReferenceCountUtil;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.SneakyThrows;
import org.apache.bifromq.inbox.rpc.proto.CommitReply;
import org.apache.bifromq.inbox.storage.proto.Fetched;
import org.apache.bifromq.inbox.storage.proto.InboxVersion;
import org.apache.bifromq.mqtt.handler.v3.MQTT3PersistentSessionHandler;
import org.apache.bifromq.mqtt.handler.v5.MQTT5PersistentSessionHandler;
import org.apache.bifromq.mqtt.utils.MQTTMessageUtils;
import org.apache.bifromq.type.QoS;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class MQTTPersistentSessionWritabilityTest extends BaseSessionHandlerTest {
    private MQTTPersistentSessionHandler handler;

    @BeforeMethod(alwaysRun = true)
    public void setup(Method method) {
        super.setup(method);
        mockInboxReader();
        mockSessionReg();
        channel = new EmbeddedChannel(true, true, new ChannelInitializer<>() {
            @Override
            protected void initChannel(Channel ch) {
                ch.attr(ChannelAttrs.MQTT_SESSION_CTX).set(sessionContext);
                ch.attr(ChannelAttrs.PEER_ADDR).set(new InetSocketAddress(remoteIp, remotePort));
                ChannelPipeline pipeline = ch.pipeline();
                pipeline.addLast(new ChannelTrafficShapingHandler(512 * 1024, 512 * 1024));
                pipeline.addLast(MqttDecoder.class.getName(), new MqttDecoder(256 * 1024));
                pipeline.addLast(buildChannelHandler());
            }
        });
        handler = (MQTTPersistentSessionHandler) channel.pipeline().last();
    }

    @SneakyThrows
    @AfterMethod(alwaysRun = true)
    public void tearDown(Method method) {
        drainOutbound(channel);
        if (channel != null && channel.isOpen()) {
            channel.close();
        }
        fetchHints.clear();
        super.tearDown(method);
    }

    @Override
    protected ChannelDuplexHandler buildChannelHandler() {
        return new ChannelDuplexHandler() {
            @Override
            public void channelActive(ChannelHandlerContext ctx) throws Exception {
                super.channelActive(ctx);
                ctx.pipeline().addLast(MQTT3PersistentSessionHandler.builder()
                    .settings(new TenantSettings(tenantId, settingProvider))
                    .tenantMeter(tenantMeter)
                    .inboxVersion(InboxVersion.newBuilder().setMod(0).setIncarnation(0).build())
                    .oomCondition(oomCondition)
                    .userSessionId(userSessionId(clientInfo))
                    .keepAliveTimeSeconds(120)
                    .clientInfo(clientInfo)
                    .noDelayLWT(null)
                    .ctx(ctx)
                    .build());
                ctx.pipeline().remove(this);
            }
        };
    }

    @Test
    public void revokeCapacityWhenChannelBecomesUnwritableAndRestoreOnWritable() {
        assertEquals(fetchHints.size(), 1);
        int initialQuota = fetchHints.get(0);
        assertTrue(initialQuota > 0);
        fetchHints.clear();

        makeChannelUnwritable(channel);
        assertEquals(fetchHints, List.of(0));

        makeChannelWritable(channel);
        assertEquals(fetchHints, List.of(0, initialQuota));
    }

    @Test
    public void noPositiveHintOnAckCommitOrTryLaterWhileUnwritable() {
        mockCheckPermission(true);
        mockInboxCommit(CommitReply.Code.OK);
        int initialQuota = fetchHints.get(0);
        assertTrue(initialQuota > 2);

        inboxFetchConsumer.accept(fetch(2, 128, QoS.AT_LEAST_ONCE));
        channel.runPendingTasks();
        MqttPublishMessage first = channel.readOutbound();
        MqttPublishMessage second = channel.readOutbound();
        int packetId1 = first.variableHeader().packetId();
        int packetId2 = second.variableHeader().packetId();
        first.release();
        second.release();

        fetchHints.clear();
        makeChannelUnwritable(channel);
        assertEquals(fetchHints, List.of(0));
        fetchHints.clear();

        // While non-writable, PUBACKs, commit OK, TRY_LATER, and BACK_PRESSURE_REJECTED must not hint > 0
        channel.writeInbound(MQTTMessageUtils.pubAckMessage(packetId1));
        channel.writeInbound(MQTTMessageUtils.pubAckMessage(packetId2));
        channel.runPendingTasks();
        inboxFetchConsumer.accept(Fetched.newBuilder().setResult(Fetched.Result.TRY_LATER).build());
        inboxFetchConsumer.accept(Fetched.newBuilder().setResult(Fetched.Result.BACK_PRESSURE_REJECTED).build());
        channel.runPendingTasks();
        channel.advanceTimeBy(60, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        channel.runPendingTasks();

        assertFalse(channel.isWritable());
        assertTrue(fetchHints.stream().noneMatch(h -> h > 0),
            "Expected no positive fetch hint while channel is non-writable, got: " + fetchHints);

        makeChannelWritable(channel);
        assertEquals(fetchHints.get(fetchHints.size() - 1), Integer.valueOf(initialQuota));
    }

    @Test
    public void cancelPendingBackPressureHintTimeoutWhenUnwritable() {
        int initialQuota = fetchHints.get(0);
        fetchHints.clear();

        inboxFetchConsumer.accept(Fetched.newBuilder().setResult(Fetched.Result.BACK_PRESSURE_REJECTED).build());
        channel.runPendingTasks();

        makeChannelUnwritable(channel);
        assertEquals(fetchHints, List.of(0));
        fetchHints.clear();

        channel.advanceTimeBy(60, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        channel.runPendingTasks();
        assertTrue(fetchHints.isEmpty(), "Pending hint timeout must not fire while unwritable: " + fetchHints);

        makeChannelWritable(channel);
        assertEquals(fetchHints, List.of(initialQuota));
    }

    @Test
    public void initialHintZeroWhenChannelStartsUnwritable() {
        fetchHints.clear();
        EmbeddedChannel unwritableCh = new EmbeddedChannel(true, true, new ChannelInitializer<>() {
            @Override
            protected void initChannel(Channel ch) {
                ch.attr(ChannelAttrs.MQTT_SESSION_CTX).set(sessionContext);
                ch.attr(ChannelAttrs.PEER_ADDR).set(new InetSocketAddress(remoteIp, remotePort));
                ch.pipeline().addLast(new ChannelTrafficShapingHandler(512 * 1024, 512 * 1024));
                ch.pipeline().addLast(MqttDecoder.class.getName(), new MqttDecoder(256 * 1024));
            }
        });
        try {
            makeChannelUnwritable(unwritableCh);
            unwritableCh.pipeline().addLast(buildChannelHandler());
            unwritableCh.pipeline().fireChannelActive();
            unwritableCh.runPendingTasks();
            assertEquals(fetchHints, List.of(0));

            makeChannelWritable(unwritableCh);
            assertEquals(fetchHints.size(), 2);
            assertTrue(fetchHints.get(1) > 0);
        } finally {
            drainOutbound(unwritableCh);
            unwritableCh.close();
        }
    }

    @Test
    public void restoreRemainingQuotaWhenUnconfirmedMessagesPresent() {
        mockCheckPermission(true);
        mockInboxCommit(CommitReply.Code.OK);
        int initialQuota = fetchHints.get(0);
        assertTrue(initialQuota > 2);

        inboxFetchConsumer.accept(fetch(2, 128, QoS.AT_LEAST_ONCE));
        channel.runPendingTasks();
        MqttPublishMessage first = channel.readOutbound();
        MqttPublishMessage second = channel.readOutbound();
        int packetId1 = first.variableHeader().packetId();
        int packetId2 = second.variableHeader().packetId();
        first.release();
        second.release();

        fetchHints.clear();
        makeChannelUnwritable(channel);
        // Repeated unwritable callback must not emit duplicate zero hints
        handler.channelWritabilityChanged(mockWritabilityCtx(channel, false));
        assertEquals(fetchHints, List.of(0));

        // Becoming writable without ACKs restores remaining quota (initialQuota - 2)
        makeChannelWritable(channel);
        assertEquals(fetchHints, List.of(0, initialQuota - 2));

        // Subsequent ACKs while writable restore full quota
        channel.writeInbound(MQTTMessageUtils.pubAckMessage(packetId1));
        channel.writeInbound(MQTTMessageUtils.pubAckMessage(packetId2));
        channel.runPendingTasks();
        assertEquals(fetchHints.get(fetchHints.size() - 1), Integer.valueOf(initialQuota));
    }

    @Test
    public void noNpeWhenInboxReaderNullOrAfterClose() {
        // Case 1: inboxReader is null when resource check rejects session setup
        when(resourceThrottler.hasResource(anyString(), eq(TotalPersistentSessions))).thenReturn(false);
        fetchHints.clear();
        AtomicReference<MQTTPersistentSessionHandler> rejectedRef = new AtomicReference<>();
        EmbeddedChannel rejectedCh = new EmbeddedChannel(true, true, new ChannelInitializer<>() {
            @Override
            protected void initChannel(Channel ch) {
                ch.attr(ChannelAttrs.MQTT_SESSION_CTX).set(sessionContext);
                ch.attr(ChannelAttrs.PEER_ADDR).set(new InetSocketAddress(remoteIp, remotePort));
                ch.pipeline().addLast(new ChannelTrafficShapingHandler(512 * 1024, 512 * 1024));
                ch.pipeline().addLast(MqttDecoder.class.getName(), new MqttDecoder(256 * 1024));
                ch.pipeline().addLast(new ChannelDuplexHandler() {
                    @Override
                    public void channelActive(ChannelHandlerContext ctx) throws Exception {
                        super.channelActive(ctx);
                        MQTT3PersistentSessionHandler h = MQTT3PersistentSessionHandler.builder()
                            .settings(new TenantSettings(tenantId, settingProvider))
                            .tenantMeter(tenantMeter)
                            .inboxVersion(InboxVersion.newBuilder().setMod(0).setIncarnation(0).build())
                            .oomCondition(oomCondition)
                            .userSessionId(userSessionId(clientInfo))
                            .keepAliveTimeSeconds(120)
                            .clientInfo(clientInfo)
                            .noDelayLWT(null)
                            .ctx(ctx)
                            .build();
                        rejectedRef.set(h);
                        ctx.pipeline().addLast(h);
                        ctx.pipeline().remove(this);
                    }
                });
            }
        });
        try {
            MQTTPersistentSessionHandler rejectedHandler = rejectedRef.get();
            rejectedHandler.channelWritabilityChanged(mockWritabilityCtx(rejectedCh, false));
            rejectedHandler.channelWritabilityChanged(mockWritabilityCtx(rejectedCh, true));
            assertTrue(fetchHints.isEmpty());
        } finally {
            drainOutbound(rejectedCh);
            rejectedCh.close();
        }

        // Case 2: after normal session close (doTearDown), writability changes must not NPE or hint
        channel.close();
        fetchHints.clear();
        handler.channelWritabilityChanged(mockWritabilityCtx(channel, false));
        handler.channelWritabilityChanged(mockWritabilityCtx(channel, true));
        assertTrue(fetchHints.isEmpty());
        verify(inboxReader).close();
    }

    @Test
    public void mqtt5PersistentSessionRevokesAndRestoresCapacity() {
        fetchHints.clear();
        EmbeddedChannel v5Ch = new EmbeddedChannel(true, true, new ChannelInitializer<>() {
            @Override
            protected void initChannel(Channel ch) {
                ch.attr(ChannelAttrs.MQTT_SESSION_CTX).set(sessionContext);
                ch.attr(ChannelAttrs.PEER_ADDR).set(new InetSocketAddress(remoteIp, remotePort));
                ch.pipeline().addLast(new ChannelTrafficShapingHandler(512 * 1024, 512 * 1024));
                ch.pipeline().addLast(MqttDecoder.class.getName(), new MqttDecoder(256 * 1024));
                ch.pipeline().addLast(new ChannelDuplexHandler() {
                    @Override
                    public void channelActive(ChannelHandlerContext ctx) throws Exception {
                        super.channelActive(ctx);
                        ctx.pipeline().addLast(MQTT5PersistentSessionHandler.builder()
                            .settings(new TenantSettings(tenantId, settingProvider))
                            .tenantMeter(tenantMeter)
                            .oomCondition(oomCondition)
                            .inboxVersion(InboxVersion.newBuilder().setMod(0).setIncarnation(0).build())
                            .connMsg(MqttMessageBuilders.connect().protocolVersion(MqttVersion.MQTT_5).build())
                            .userSessionId(userSessionId(clientInfo))
                            .keepAliveTimeSeconds(120)
                            .sessionExpirySeconds(120)
                            .clientInfo(clientInfo)
                            .noDelayLWT(null)
                            .ctx(ctx)
                            .build());
                        ctx.pipeline().remove(this);
                    }
                });
            }
        });
        try {
            assertEquals(fetchHints.size(), 1);
            int initialQuota = fetchHints.get(0);
            assertTrue(initialQuota > 0);
            fetchHints.clear();

            makeChannelUnwritable(v5Ch);
            assertEquals(fetchHints, List.of(0));

            makeChannelWritable(v5Ch);
            assertEquals(fetchHints, List.of(0, initialQuota));
        } finally {
            drainOutbound(v5Ch);
            v5Ch.close();
        }
    }

    private void makeChannelUnwritable(EmbeddedChannel ch) {
        ch.writeOneOutbound(MQTTMessageUtils.largeMqttMessage(300 * 1024));
        ch.writeOneOutbound(MQTTMessageUtils.largeMqttMessage(300 * 1024));
        ch.runPendingTasks();
        assertFalse(ch.isWritable());
    }

    private void makeChannelWritable(EmbeddedChannel ch) {
        ch.flush();
        drainOutbound(ch);
        ch.runPendingTasks();
        assertTrue(ch.isWritable());
    }

    private void drainOutbound(EmbeddedChannel ch) {
        if (ch == null) {
            return;
        }
        Object msg;
        while ((msg = ch.readOutbound()) != null) {
            ReferenceCountUtil.release(msg);
        }
    }

    private ChannelHandlerContext mockWritabilityCtx(EmbeddedChannel realCh, boolean writable) {
        ChannelHandlerContext mockCtx = mock(ChannelHandlerContext.class);
        Channel fakeCh = mock(Channel.class);
        when(fakeCh.isWritable()).thenReturn(writable);
        when(fakeCh.eventLoop()).thenReturn(realCh.eventLoop());
        when(fakeCh.pipeline()).thenReturn(realCh.pipeline());
        when(fakeCh.config()).thenReturn(realCh.config());
        when(mockCtx.channel()).thenReturn(fakeCh);
        when(mockCtx.executor()).thenReturn(realCh.eventLoop());
        return mockCtx;
    }
}
