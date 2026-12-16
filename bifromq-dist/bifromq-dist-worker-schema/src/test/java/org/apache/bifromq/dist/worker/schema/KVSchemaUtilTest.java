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

package org.apache.bifromq.dist.worker.schema;

import static org.apache.bifromq.dist.worker.schema.KVSchemaUtil.buildMatchRoute;
import static org.apache.bifromq.dist.worker.schema.KVSchemaUtil.toGroupRouteKey;
import static org.apache.bifromq.dist.worker.schema.KVSchemaUtil.toNormalRouteKey;
import static org.apache.bifromq.dist.worker.schema.KVSchemaUtil.toReceiverUrl;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.google.protobuf.ByteString;
import java.util.HexFormat;
import java.util.List;
import org.apache.bifromq.dist.rpc.proto.MatchRoute;
import org.apache.bifromq.dist.rpc.proto.RouteGroup;
import org.apache.bifromq.dist.worker.schema.cache.GroupMatching;
import org.apache.bifromq.dist.worker.schema.cache.Matching;
import org.apache.bifromq.dist.worker.schema.cache.NormalMatching;
import org.apache.bifromq.dist.worker.schema.cache.RouteDetailCache;
import org.apache.bifromq.type.MatchInfo;
import org.apache.bifromq.type.RouteMatcher;
import org.apache.bifromq.util.BSUtil;
import org.apache.bifromq.util.TopicUtil;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class KVSchemaUtilTest {
    private static final int MqttBroker = 0;
    private static final int InboxService = 1;
    private static final int RuleEngine = 2;

    @DataProvider
    public Object[][] receiverLengths() {
        return new Object[][] {
                {32767, "7fff"},
                {32768, "8000"},
                {65535, "ffff"},
                {65536, "00010000ffffff"},
                {70000, "00011170ffffff"}
        };
    }

    @Test(dataProvider = "receiverLengths")
    public void normalReceiverLengthSuffix(int bytes, String lengthHex) {
        RouteMatcher matcher = TopicUtil.from("a//b");
        String receiver = toReceiverUrl(InboxService, "r".repeat(bytes - 6), "界");
        ByteString key = toNormalRouteKey("t", matcher, receiver);
        ByteString suffix = ByteString.copyFrom(HexFormat.of().parseHex(lengthHex));
        assertTrue(key.endsWith(ByteString.copyFromUtf8(receiver).concat(suffix)));
        assertEquals(RouteDetailCache.receiverBytesLen(key), bytes);
        assertEquals(KVSchemaUtil.parseFlag(key), KVSchemaConstants.FLAG_NORMAL);
        assertEquals(RouteDetailCache.get(key).receiverUrl(), receiver);
        assertEquals(RouteDetailCache.get(key).matcher(), matcher);
    }

    @Test
    public void sharedRouteGroupLengthBoundary() {
        for (int bytes : new int[] {65535, 65536}) {
            String group = "g".repeat(bytes - 3) + "界";
            for (String prefix : List.of("$share/", "$oshare/")) {
                RouteMatcher matcher = TopicUtil.from(prefix + group + "/a/b");
                ByteString key = toGroupRouteKey("t", matcher);
                byte flag = prefix.equals("$share/")
                    ? KVSchemaConstants.FLAG_UNORDERED : KVSchemaConstants.FLAG_ORDERED;
                assertEquals(KVSchemaUtil.parseFlag(key), flag);
                assertEquals(RouteDetailCache.get(key).matcher(), matcher);
            }
        }
    }

    @Test
    public void nonemptyRouteKeysKeepExistingBytes() {
        assertEquals(toNormalRouteKey("t", TopicUtil.from("a/b"), toReceiverUrl(0, "r1", "d")),
            ByteString.copyFrom(HexFormat.of().parseHex("0000017461006200006e013000723100640006")));
        assertEquals(toGroupRouteKey("t", TopicUtil.from("$share/g/a/b")),
            ByteString.copyFrom(HexFormat.of().parseHex("0000017461006200006702670001")));
        assertEquals(toGroupRouteKey("t", TopicUtil.from("$oshare/g/a/b")),
            ByteString.copyFrom(HexFormat.of().parseHex("0000017461006200006703670001")));
    }

    @Test
    public void emptyLevelEncodingRoundTripsAllRouteTypes() {
        String receiver = toReceiverUrl(0, "r1", "d");
        for (String filter : List.of("/", "//", "/a", "a/", "a//x", "+/", "/#", "a/\uFFFD", "a/ÿ")) {
            var normal = TopicUtil.from(filter);
            assertEquals(buildMatchRoute(toNormalRouteKey("t", normal, receiver), BSUtil.toByteString(1L)).matcher,
                normal);
            for (String prefix : List.of("$share/g/", "$oshare/g/")) {
                var shared = TopicUtil.from(prefix + filter);
                assertEquals(buildMatchRoute(toGroupRouteKey("t", shared),
                    RouteGroup.newBuilder().putMembers(receiver, 1L).build().toByteString()).matcher, shared);
            }
        }
        assertEquals(KVSchemaUtil.tenantRouteStartKey("t", List.of("a", "", "x")),
            ByteString.copyFrom(HexFormat.of().parseHex("000001746100ff00780000")));
        assertEquals(KVSchemaUtil.tenantRouteStartKey("t", List.of("", "a")),
            ByteString.copyFrom(HexFormat.of().parseHex("00000174ff00610000")));
        assertEquals(KVSchemaUtil.tenantRouteStartKey("t", List.of("a", "")),
            ByteString.copyFrom(HexFormat.of().parseHex("000001746100ff0000")));
    }

    @Test
    public void testNormalMatchingIntern() {
        String tenantId = "tenantId";
        String topicFilter = "/a/b/c";
        RouteMatcher matcher = TopicUtil.from(topicFilter);
        MatchRoute route = MatchRoute.newBuilder()
            .setMatcher(matcher)
            .setBrokerId(MqttBroker)
            .setReceiverId("inbox1")
            .setDelivererKey("delivererKey1")
            .setIncarnation(1L)
            .build();
        ByteString key = toNormalRouteKey(tenantId, matcher, toReceiverUrl(route));
        Matching matching1 = buildMatchRoute(key, BSUtil.toByteString(route.getIncarnation()));
        Matching matching2 = buildMatchRoute(key, BSUtil.toByteString(route.getIncarnation()));
        assertSame(matching1, matching2);
    }

    @Test
    public void testGroupMatchingIntern() {
        String origTopicFilter = "$share/group//a/b/c";
        RouteMatcher matcher = TopicUtil.from(origTopicFilter);
        MatchRoute route = MatchRoute.newBuilder()
            .setMatcher(matcher)
            .setBrokerId(MqttBroker)
            .setReceiverId("inbox1")
            .setDelivererKey("server1")
            .setIncarnation(1L)
            .build();

        String scopedReceiverId = toReceiverUrl(MqttBroker, "inbox1", "server1");
        ByteString key = toGroupRouteKey("tenantId", matcher);
        RouteGroup groupMembers = RouteGroup.newBuilder()
            .putMembers(scopedReceiverId, route.getIncarnation())
            .build();
        Matching matching1 = buildMatchRoute(key, groupMembers.toByteString());
        Matching matching2 = buildMatchRoute(key, groupMembers.toByteString());
        assertSame(matching1, matching2);
    }

    @Test
    public void testParseNormalMatchRecord() {
        String tenantId = "tenantId";
        String topicFilter = "/a/b/c";
        RouteMatcher matcher = TopicUtil.from(topicFilter);
        String receiverUrl = toReceiverUrl(MqttBroker, "inbox1", "delivererKey1");
        MatchRoute route = MatchRoute.newBuilder()
            .setMatcher(matcher)
            .setBrokerId(MqttBroker)
            .setReceiverId("inbox1")
            .setDelivererKey("delivererKey1")
            .setIncarnation(1L)
            .build();
        ByteString key = toNormalRouteKey(tenantId, matcher, toReceiverUrl(route));
        Matching matching = buildMatchRoute(key, BSUtil.toByteString(route.getIncarnation()));
        assertEquals(matching.tenantId(), tenantId);
        assertEquals(matching.mqttTopicFilter(), topicFilter);
        assertTrue(matching instanceof NormalMatching);
        assertEquals(((NormalMatching) matching).receiverUrl(), receiverUrl);

        MatchInfo matchInfo = ((NormalMatching) matching).matchInfo();
        assertEquals(matchInfo.getReceiverId(), route.getReceiverId());
        assertEquals(matchInfo.getIncarnation(), route.getIncarnation());

        assertEquals(((NormalMatching) matching).subBrokerId(), MqttBroker);
        assertEquals(((NormalMatching) matching).delivererKey(), route.getDelivererKey());
    }

    @Test
    public void testParseGroupMatchRecord() {
        String origTopicFilter = "$share/group//a/b/c";
        RouteMatcher matcher = TopicUtil.from(origTopicFilter);
        MatchRoute route = MatchRoute.newBuilder()
            .setMatcher(matcher)
            .setBrokerId(MqttBroker)
            .setReceiverId("inbox1")
            .setDelivererKey("server1")
            .setIncarnation(1L)
            .build();

        String scopedReceiverId = toReceiverUrl(MqttBroker, "inbox1", "server1");
        ByteString key = toGroupRouteKey("tenantId", matcher);
        RouteGroup groupMembers = RouteGroup.newBuilder()
            .putMembers(scopedReceiverId, route.getIncarnation())
            .build();
        Matching matching = buildMatchRoute(key, groupMembers.toByteString());
        assertEquals(matching.tenantId(), "tenantId");
        assertEquals(matching.matcher.getFilterLevelList(), TopicUtil.parse("/a/b/c", false));
        assertEquals(matching.mqttTopicFilter(), origTopicFilter);
        assertTrue(matching instanceof GroupMatching);
        assertEquals(((GroupMatching) matching).receivers().get(scopedReceiverId), 1);
        assertEquals(((GroupMatching) matching).receiverList.get(0).receiverUrl(), scopedReceiverId);
        assertEquals(((GroupMatching) matching).receiverList.get(0).incarnation(), route.getIncarnation());

        MatchInfo matchInfo = ((GroupMatching) matching).receiverList.get(0).matchInfo();
        assertEquals(matchInfo.getReceiverId(), "inbox1");
        assertEquals(((GroupMatching) matching).receiverList.get(0).subBrokerId(), MqttBroker);
        assertEquals(((GroupMatching) matching).receiverList.get(0).delivererKey(), "server1");
    }
}
