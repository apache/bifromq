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

package org.apache.bifromq.mqtt.handler.v5;

import static org.apache.bifromq.mqtt.handler.MQTTSessionIdUtil.userSessionId;
import static org.apache.bifromq.mqtt.handler.v5.MQTT5MessageUtils.toUserProperties;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.google.protobuf.ByteString;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.traffic.ChannelTrafficShapingHandler;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bifromq.basehlc.HLC;
import org.apache.bifromq.mqtt.handler.BaseSessionHandlerTest;
import org.apache.bifromq.mqtt.handler.ChannelAttrs;
import org.apache.bifromq.mqtt.handler.TenantSettings;
import org.apache.bifromq.mqtt.session.IMQTTTransientSession;
import org.apache.bifromq.mqtt.spi.UserProperty;
import org.apache.bifromq.mqtt.utils.MQTTMessageUtils;
import org.apache.bifromq.plugin.authprovider.type.CheckResult;
import org.apache.bifromq.plugin.authprovider.type.Granted;
import org.apache.bifromq.type.ClientInfo;
import org.apache.bifromq.type.Message;
import org.apache.bifromq.type.QoS;
import org.apache.bifromq.type.StringPair;
import org.apache.bifromq.type.TopicFilterOption;
import org.apache.bifromq.type.TopicMessagePack;
import org.apache.bifromq.type.UserProperties;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class TransientSessionCustomizedUserPropsTest extends BaseSessionHandlerTest {
    private MQTT5TransientSessionHandler transientSessionHandler;

    @BeforeMethod(alwaysRun = true)
    public void setup(Method method) {
        super.setup(method);
        ChannelDuplexHandler sessionHandlerAdder = buildChannelHandler();
        mockInboxReader();
        channel = new EmbeddedChannel(true, true, new ChannelInitializer<>() {
            @Override
            protected void initChannel(Channel ch) {
                ch.attr(ChannelAttrs.MQTT_SESSION_CTX).set(sessionContext);
                ch.attr(ChannelAttrs.PEER_ADDR).set(new InetSocketAddress(remoteIp, remotePort));
                ChannelPipeline pipeline = ch.pipeline();
                pipeline.addLast(new ChannelTrafficShapingHandler(512 * 1024, 512 * 1024));
                pipeline.addLast(MqttDecoder.class.getName(), new MqttDecoder(256 * 1024));
                pipeline.addLast(sessionHandlerAdder);
            }
        });
        transientSessionHandler = (MQTT5TransientSessionHandler) channel.pipeline().last();
    }

    @Override
    protected ChannelDuplexHandler buildChannelHandler() {
        return new ChannelDuplexHandler() {
            @Override
            public void channelActive(ChannelHandlerContext ctx) throws Exception {
                super.channelActive(ctx);
                ctx.pipeline().addLast(MQTT5TransientSessionHandler.builder()
                    .settings(new TenantSettings(tenantId, settingProvider))
                    .tenantMeter(tenantMeter)
                    .oomCondition(oomCondition)
                    .connMsg(MqttMessageBuilders.connect()
                        .protocolVersion(MqttVersion.MQTT_5)
                        .build())
                    .userSessionId(userSessionId(clientInfo))
                    .keepAliveTimeSeconds(120)
                    .clientInfo(clientInfo)
                    .willMessage(null).ctx(ctx)
                    .build());
                ctx.pipeline().remove(this);
            }
        };
    }

    @Test
    public void grantUserPropsForSub() {
        UserProperties grantedUserProps = UserProperties.newBuilder()
            .addUserProperties(StringPair.newBuilder()
                .setKey("key2")
                .setValue("value2")
                .build())
            .build();
        when(authProvider.checkPermission(any(ClientInfo.class), any()))
            .thenReturn(CompletableFuture.completedFuture(
                CheckResult.newBuilder()
                    .setGranted(Granted.newBuilder()
                        .setUserProps(grantedUserProps)
                        .build())
                    .build()));
        mockDistMatch(true);
        mockRetainMatch();
        int[] qos = {0};
        MqttSubscribeMessage subMessage = MQTTMessageUtils.qoSMqttSubMessages(new String[] {topicFilter}, qos);
        channel.writeInbound(subMessage);
        MqttSubAckMessage subAckMessage = channel.readOutbound();
        verifySubAck(subAckMessage, new int[] {0});

        ArgumentCaptor<Long> longCaptor = ArgumentCaptor.forClass(Long.class);
        verify(localDistService).match(anyLong(), eq(topicFilter), longCaptor.capture(), any());

        when(userPropsCustomizer.outbound(anyString(), any(), any(), anyString(), any(), any(), anyLong()))
            .thenReturn(List.of(new UserProperty("key1", "value1")));

        TopicMessagePack pack = TopicMessagePack.newBuilder()
            .setTopic(topic)
            .addMessage(TopicMessagePack.PublisherPack.newBuilder()
                .setPublisher(ClientInfo.newBuilder().build())
                .addMessage(Message.newBuilder()
                    .setMessageId(0)
                    .setExpiryInterval(Integer.MAX_VALUE)
                    .setPayload(ByteString.EMPTY)
                    .setTimestamp(HLC.INST.get())
                    .setPubQoS(QoS.AT_MOST_ONCE)
                    .build()))
            .build();

        transientSessionHandler.publish(pack,
            Collections.singleton(new IMQTTTransientSession.MatchedTopicFilter(topicFilter, longCaptor.getValue())));
        channel.runPendingTasks();
        MqttPublishMessage message = channel.readOutbound();
        UserProperties userProperties = toUserProperties(message.variableHeader().properties());
        assertEquals(userProperties.getUserPropertiesList().size(), 1);
        StringPair userProperty = userProperties.getUserPropertiesList().get(0);
        assertEquals(userProperty.getKey(), "key1");
        assertEquals(userProperty.getValue(), "value1");

        ArgumentCaptor<TopicFilterOption> topicFilterOptionCaptor = ArgumentCaptor.forClass(TopicFilterOption.class);
        verify(userPropsCustomizer).outbound(anyString(), any(), any(), eq(topicFilter),
            topicFilterOptionCaptor.capture(), any(), anyLong());
        TopicFilterOption topicFilterOption = topicFilterOptionCaptor.getValue();
        assertEquals(topicFilterOption.getUserProperties(), grantedUserProps);
    }

    @Test
    public void inboundUserPropsForTopicAliasPubQoS0() {
        mockCheckPermission(true);
        mockDistDist(true);
        when(userPropsCustomizer.inbound(anyString(), any(), any(), any(), anyLong()))
            .thenAnswer(inv -> {
                String resolvedTopic = inv.getArgument(0);
                return resolvedTopic.isEmpty()
                    ? List.of()
                    : List.of(new UserProperty("resolved-topic", resolvedTopic));
            });

        // Baseline non-alias QoS 0 publish
        String baselineTopic = "baseline/topic";
        channel.writeInbound(MQTTMessageUtils.publishQoS0Message(baselineTopic, 0));
        // Register alias 1 -> topic
        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS0Message(topic, 0, 1));
        // Alias-only QoS 0 publish (empty wire topic + alias 1)
        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS0Message("", 0, 1));

        verify(userPropsCustomizer, never()).inbound(eq(""), any(), any(), any(), anyLong());
        verify(userPropsCustomizer, times(1))
            .inbound(eq(baselineTopic), eq(QoS.AT_MOST_ONCE), any(), eq(clientInfo), anyLong());
        verify(userPropsCustomizer, times(2))
            .inbound(eq(topic), eq(QoS.AT_MOST_ONCE), any(), eq(clientInfo), anyLong());

        ArgumentCaptor<Message> msgCaptor = ArgumentCaptor.forClass(Message.class);
        verify(distClient, times(2)).pub(anyLong(), eq(topic), msgCaptor.capture(), eq(clientInfo));
        for (Message distMsg : msgCaptor.getAllValues()) {
            assertEquals(distMsg.getUserProperties().getUserPropertiesList(),
                List.of(StringPair.newBuilder().setKey("resolved-topic").setValue(topic).build()));
        }
    }

    @Test
    public void inboundUserPropsForTopicAliasPubQoS1() {
        mockCheckPermission(true);
        mockDistDist(true);
        when(userPropsCustomizer.inbound(anyString(), any(), any(), any(), anyLong()))
            .thenAnswer(inv -> {
                String resolvedTopic = inv.getArgument(0);
                return resolvedTopic.isEmpty()
                    ? List.of()
                    : List.of(new UserProperty("resolved-topic", resolvedTopic));
            });

        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS1Message(topic, 1, 1));
        MqttMessage ack1 = channel.readOutbound();
        assertEquals(((MqttMessageIdVariableHeader) ack1.variableHeader()).messageId(), 1);

        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS1Message("", 2, 1));
        MqttMessage ack2 = channel.readOutbound();
        assertEquals(((MqttMessageIdVariableHeader) ack2.variableHeader()).messageId(), 2);

        verify(userPropsCustomizer, never()).inbound(eq(""), any(), any(), any(), anyLong());
        verify(userPropsCustomizer, times(2))
            .inbound(eq(topic), eq(QoS.AT_LEAST_ONCE), any(), eq(clientInfo), anyLong());

        ArgumentCaptor<Message> msgCaptor = ArgumentCaptor.forClass(Message.class);
        verify(distClient, times(2)).pub(anyLong(), eq(topic), msgCaptor.capture(), eq(clientInfo));
        for (Message distMsg : msgCaptor.getAllValues()) {
            assertEquals(distMsg.getUserProperties().getUserPropertiesList(),
                List.of(StringPair.newBuilder().setKey("resolved-topic").setValue(topic).build()));
        }
    }

    @Test
    public void inboundUserPropsForTopicAliasPubQoS2() {
        mockCheckPermission(true);
        mockDistDist(true);
        when(userPropsCustomizer.inbound(anyString(), any(), any(), any(), anyLong()))
            .thenAnswer(inv -> {
                String resolvedTopic = inv.getArgument(0);
                return resolvedTopic.isEmpty()
                    ? List.of()
                    : List.of(new UserProperty("resolved-topic", resolvedTopic));
            });

        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS2Message(topic, 1, 1));
        MqttMessage rec1 = channel.readOutbound();
        assertEquals(((MqttMessageIdVariableHeader) rec1.variableHeader()).messageId(), 1);

        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS2Message("", 2, 1));
        MqttMessage rec2 = channel.readOutbound();
        assertEquals(((MqttMessageIdVariableHeader) rec2.variableHeader()).messageId(), 2);

        verify(userPropsCustomizer, never()).inbound(eq(""), any(), any(), any(), anyLong());
        verify(userPropsCustomizer, times(2))
            .inbound(eq(topic), eq(QoS.EXACTLY_ONCE), any(), eq(clientInfo), anyLong());

        ArgumentCaptor<Message> msgCaptor = ArgumentCaptor.forClass(Message.class);
        verify(distClient, times(2)).pub(anyLong(), eq(topic), msgCaptor.capture(), eq(clientInfo));
        for (Message distMsg : msgCaptor.getAllValues()) {
            assertEquals(distMsg.getUserProperties().getUserPropertiesList(),
                List.of(StringPair.newBuilder().setKey("resolved-topic").setValue(topic).build()));
        }
    }

    @Test
    public void inboundUserPropsForReboundTopicAliasAndWireUserProps() {
        mockCheckPermission(true);
        mockDistDist(true);
        when(userPropsCustomizer.inbound(anyString(), any(), any(), any(), anyLong()))
            .thenAnswer(inv -> {
                String resolvedTopic = inv.getArgument(0);
                return resolvedTopic.isEmpty()
                    ? List.of()
                    : List.of(new UserProperty("resolved-topic", resolvedTopic));
            });

        String topicV1 = "topic/v1";
        String topicV2 = "topic/v2";
        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS0Message(topicV1, 0, 1));
        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS0Message("", 0, 1));
        // Rebind alias 1 to topicV2 and send alias-only publish with a wire user property
        channel.writeInbound(MQTTMessageUtils.publishMQTT5QoS0Message(topicV2, 0, 1));
        MqttProperties props = MQTT5MessageUtils.mqttProps()
            .addTopicAlias(1)
            .addUserProperty("wire-key", "wire-val")
            .build();
        MqttPublishMessage aliasOnlyWithWireProp = new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
            new MqttPublishVariableHeader("", 0, props),
            Unpooled.wrappedBuffer("payload".getBytes()));
        channel.writeInbound(aliasOnlyWithWireProp);

        verify(userPropsCustomizer, never()).inbound(eq(""), any(), any(), any(), anyLong());
        verify(userPropsCustomizer, times(2))
            .inbound(eq(topicV1), eq(QoS.AT_MOST_ONCE), any(), eq(clientInfo), anyLong());
        verify(userPropsCustomizer, times(2))
            .inbound(eq(topicV2), eq(QoS.AT_MOST_ONCE), any(), eq(clientInfo), anyLong());

        ArgumentCaptor<Message> v2Captor = ArgumentCaptor.forClass(Message.class);
        verify(distClient, times(2)).pub(anyLong(), eq(topicV2), v2Captor.capture(), eq(clientInfo));
        Message aliasOnlyDistMsg = v2Captor.getAllValues().get(1);
        assertEquals(aliasOnlyDistMsg.getUserProperties().getUserPropertiesList(), List.of(
            StringPair.newBuilder().setKey("wire-key").setValue("wire-val").build(),
            StringPair.newBuilder().setKey("resolved-topic").setValue(topicV2).build()));
    }
}
