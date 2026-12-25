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

import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL;
import static io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType.WILL_DELAY_INTERVAL;
import static org.testng.Assert.assertEquals;

import com.google.protobuf.ByteString;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttVersion;
import java.util.Collections;
import java.util.Optional;
import org.apache.bifromq.inbox.storage.proto.LWT;
import org.apache.bifromq.mqtt.spi.IUserPropsCustomizer;
import org.apache.bifromq.mqtt.spi.UserProperty;
import org.apache.bifromq.type.ClientInfo;
import org.apache.bifromq.type.Message;
import org.apache.bifromq.type.QoS;
import org.apache.bifromq.type.TopicFilterOption;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class MQTT5MessageUtilsTest {
    private final IUserPropsCustomizer noExtraUserProps = new IUserPropsCustomizer() {
        @Override
        public Iterable<UserProperty> inbound(String topic, QoS pubQoS, ByteString payload,
                                              ClientInfo publisher, long hlc) {
            return Collections.emptyList();
        }

        @Override
        public Iterable<UserProperty> outbound(String topic, Message message, ClientInfo publisher,
                                               String topicFilter, TopicFilterOption option, ClientInfo subscriber,
                                               long hlc) {
            return Collections.emptyList();
        }
    };

    @DataProvider
    public Object[][] fourByteIntegers() {
        // Four Byte Integer properties are unsigned; Netty decodes them into a signed int
        return new Object[][] {
            {0L, 0},
            {7L, 7},
            {2147483647L, Integer.MAX_VALUE},
            {2147483648L, Integer.MAX_VALUE},
            {4294967295L, Integer.MAX_VALUE}
        };
    }

    @Test(dataProvider = "fourByteIntegers")
    public void messageExpiryInterval(long wireValue, int expected) {
        MqttProperties props = new MqttProperties();
        props.add(new MqttProperties.IntegerProperty(PUBLICATION_EXPIRY_INTERVAL.value(), (int) wireValue));

        assertEquals(MQTT5MessageUtils.messageExpiryInterval(props), Optional.of(expected));
        Message message = MQTT5MessageUtils.toMessage(1, QoS.AT_LEAST_ONCE, false, props,
            ByteString.EMPTY, 0, Collections.emptyList());
        assertEquals(message.getExpiryInterval(), expected);
    }

    @Test(dataProvider = "fourByteIntegers")
    public void willDelayInterval(long wireValue, int expected) {
        MqttProperties willProps = new MqttProperties();
        willProps.add(new MqttProperties.IntegerProperty(WILL_DELAY_INTERVAL.value(), (int) wireValue));
        MqttConnectMessage connMsg = MqttMessageBuilders.connect()
            .clientId("client")
            .protocolVersion(MqttVersion.MQTT_5)
            .willFlag(true)
            .willTopic("will/topic")
            .willMessage("will")
            .willProperties(willProps)
            .build();

        LWT lwt = MQTT5MessageUtils.toWillMessage(connMsg, ClientInfo.getDefaultInstance(), noExtraUserProps);
        assertEquals(lwt.getDelaySeconds(), expected);
    }
}
