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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.google.protobuf.ByteString;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.bifromq.mqtt.spi.IUserPropsCustomizer;
import org.apache.bifromq.mqtt.spi.UserProperty;
import org.apache.bifromq.type.ClientInfo;
import org.apache.bifromq.type.Message;
import org.apache.bifromq.type.QoS;
import org.apache.bifromq.type.StringPair;
import org.testng.annotations.Test;

public class MQTT5MessageUtilsTest {
    @Test
    public void toMessagePassesResolvedTopicForAliasOnlyPublish() {
        String resolvedTopic = "devices/alpha/telemetry";
        ClientInfo publisher = ClientInfo.newBuilder().setTenantId("tenantA").build();
        ByteString payload = ByteString.copyFrom("hello", StandardCharsets.UTF_8);
        MqttProperties props = MQTT5MessageUtils.mqttProps()
            .addTopicAlias(1)
            .addUserProperty("wire-k", "wire-v")
            .build();
        MqttPublishMessage pubMsg = new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_LEAST_ONCE, true, 0),
            new MqttPublishVariableHeader("", 7, props),
            Unpooled.wrappedBuffer(payload.toByteArray()));

        IUserPropsCustomizer customizer = mock(IUserPropsCustomizer.class);
        when(customizer.inbound(eq(resolvedTopic), eq(QoS.AT_LEAST_ONCE), eq(payload), eq(publisher), anyLong()))
            .thenReturn(List.of(new UserProperty("custom-k", resolvedTopic)));

        Message distMsg = MQTT5MessageUtils.toMessage(resolvedTopic, pubMsg, publisher, customizer);

        verify(customizer).inbound(eq(resolvedTopic), eq(QoS.AT_LEAST_ONCE), eq(payload), eq(publisher), anyLong());
        assertEquals(distMsg.getMessageId(), 7);
        assertEquals(distMsg.getPubQoS(), QoS.AT_LEAST_ONCE);
        assertEquals(distMsg.getPayload(), payload);
        assertEquals(distMsg.getUserProperties().getUserPropertiesList(), List.of(
            StringPair.newBuilder().setKey("wire-k").setValue("wire-v").build(),
            StringPair.newBuilder().setKey("custom-k").setValue(resolvedTopic).build()));
    }

    @Test
    public void toMessagePassesLiteralTopicForRegularPublish() {
        String literalTopic = "sensors/temp";
        ClientInfo publisher = ClientInfo.newBuilder().setTenantId("tenantA").build();
        ByteString payload = ByteString.copyFrom("22C", StandardCharsets.UTF_8);
        MqttPublishMessage pubMsg = new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_MOST_ONCE, false, 0),
            new MqttPublishVariableHeader(literalTopic, 0, MqttProperties.NO_PROPERTIES),
            Unpooled.wrappedBuffer(payload.toByteArray()));

        IUserPropsCustomizer customizer = mock(IUserPropsCustomizer.class);
        when(customizer.inbound(eq(literalTopic), eq(QoS.AT_MOST_ONCE), any(), eq(publisher), anyLong()))
            .thenReturn(List.of(new UserProperty("source", "regular")));

        Message distMsg = MQTT5MessageUtils.toMessage(literalTopic, pubMsg, publisher, customizer);

        verify(customizer).inbound(eq(literalTopic), eq(QoS.AT_MOST_ONCE), eq(payload), eq(publisher), anyLong());
        assertEquals(distMsg.getUserProperties().getUserPropertiesList(), List.of(
            StringPair.newBuilder().setKey("source").setValue("regular").build()));
    }
}
