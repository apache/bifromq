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

package org.apache.bifromq.dist.worker.schema.cache;

import static org.apache.bifromq.dist.worker.schema.KVSchemaConstants.EXTENDED_LENGTH;
import static org.apache.bifromq.dist.worker.schema.KVSchemaConstants.FLAG_NORMAL;
import static org.apache.bifromq.dist.worker.schema.KVSchemaConstants.FLAG_ORDERED;
import static org.apache.bifromq.dist.worker.schema.KVSchemaConstants.FLAG_UNORDERED;
import static org.apache.bifromq.dist.worker.schema.KVSchemaConstants.SCHEMA_VER;
import static org.apache.bifromq.util.BSUtil.toInt;
import static org.apache.bifromq.util.BSUtil.toShort;
import static org.apache.bifromq.util.TopicConst.DELIMITER;
import static org.apache.bifromq.util.TopicConst.ORDERED_SHARE;
import static org.apache.bifromq.util.TopicConst.UNORDERED_SHARE;
import static org.apache.bifromq.util.TopicUtil.parse;
import static org.apache.bifromq.util.TopicUtil.unescape;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Interner;
import com.google.protobuf.ByteString;
import org.apache.bifromq.type.RouteMatcher;

public class RouteDetailCache {
    private static final Interner<ByteString> ROUTE_KEY_INTERNER = Interner.newWeakInterner();
    private static final Interner<String> TENANTID_INTERNER = Interner.newWeakInterner();
    private static final Interner<String> MQTT_TOPICFILTER__INTERNER = Interner.newWeakInterner();
    private static final Interner<RouteMatcher> ROUTE_MATCHER_INTERNER = Interner.newWeakInterner();
    private static final Cache<String, RouteMatcher> ROUTE_MATCHER_CACHE = Caffeine.newBuilder()
        .weakKeys()
        .weakValues()
        .build();
    private static final Cache<ByteString, RouteDetail> ROUTE_DETAIL_CACHE = Caffeine.newBuilder()
        .weakKeys()
        .weakValues()
        .build();

    public static RouteDetail get(ByteString routeKey) {
        // <VER><LENGTH_PREFIX_TENANT_ID><ESCAPED_TOPIC_FILTER><SEP><BUCKET_BYTE><FLAG_BYTE><LENGTH_SUFFIX_RECEIVER_BYTES>
        return ROUTE_DETAIL_CACHE.get(ROUTE_KEY_INTERNER.intern(routeKey), k -> {
            short tenantIdLen = tenantIdLen(k);
            int tenantIdStartIdx = SCHEMA_VER.size() + Short.BYTES;
            int escapedTopicFilterStartIdx = tenantIdStartIdx + tenantIdLen;
            int receiverBytesLen = receiverBytesLen(k);
            int receiverBytesStartIdx = receiverStartIndex(k, receiverBytesLen);
            int receiverBytesEndIdx = receiverBytesStartIdx + receiverBytesLen;
            int flagByteIdx = receiverBytesStartIdx - 1;
            int separatorBytesIdx = flagByteIdx - 1 - 2; // 2 bytes separator
            String receiverInfo = k.substring(receiverBytesStartIdx, receiverBytesEndIdx).toStringUtf8();
            byte flag = k.byteAt(flagByteIdx);

            String tenantId = TENANTID_INTERNER.intern(
                k.substring(tenantIdStartIdx, escapedTopicFilterStartIdx).toStringUtf8());
            String escapedTopicFilter = decodeFilter(k, escapedTopicFilterStartIdx, separatorBytesIdx);
            switch (flag) {
                case FLAG_NORMAL -> {
                    String mqttTopicFilter = unescape(escapedTopicFilter);
                    RouteMatcher matcher = ROUTE_MATCHER_CACHE.get(MQTT_TOPICFILTER__INTERNER.intern(mqttTopicFilter),
                        t -> ROUTE_MATCHER_INTERNER.intern(RouteMatcher.newBuilder()
                            .setType(RouteMatcher.Type.Normal)
                            .addAllFilterLevel(parse(escapedTopicFilter, true))
                            .setMqttTopicFilter(t)
                            .build()));
                    return new RouteDetail(tenantId, matcher, receiverInfo); // receiverInfo is the receiverUrl
                }
                case FLAG_UNORDERED -> {
                    String mqttTopicFilter =
                        UNORDERED_SHARE + DELIMITER + receiverInfo + DELIMITER + unescape(escapedTopicFilter);
                    RouteMatcher matcher = ROUTE_MATCHER_CACHE.get(MQTT_TOPICFILTER__INTERNER.intern(mqttTopicFilter),
                        t -> ROUTE_MATCHER_INTERNER.intern(RouteMatcher.newBuilder()
                            .setType(RouteMatcher.Type.UnorderedShare)
                            .addAllFilterLevel(parse(escapedTopicFilter, true))
                            .setGroup(receiverInfo) // receiverInfo is the group name
                            .setMqttTopicFilter(t)
                            .build()));
                    return new RouteDetail(tenantId, matcher, null);
                }
                case FLAG_ORDERED -> {
                    String mqttTopicFilter =
                        ORDERED_SHARE + DELIMITER + receiverInfo + DELIMITER + unescape(escapedTopicFilter);
                    RouteMatcher matcher = ROUTE_MATCHER_CACHE.get(MQTT_TOPICFILTER__INTERNER.intern(mqttTopicFilter),
                        t -> ROUTE_MATCHER_INTERNER.intern(RouteMatcher.newBuilder()
                            .setType(RouteMatcher.Type.OrderedShare)
                            .addAllFilterLevel(parse(escapedTopicFilter, true))
                            .setGroup(receiverInfo) // group name
                            .setMqttTopicFilter(t)
                            .build()));
                    return new RouteDetail(tenantId, matcher, null);
                }
                default -> throw new UnsupportedOperationException("Unknown route type: " + flag);
            }
        });
    }

    private static String decodeFilter(ByteString key, int start, int end) {
        StringBuilder decoded = null;
        for (int i = start; i < end; i++) {
            if (key.byteAt(i) == (byte) 0xFF) {
                if (decoded == null) {
                    decoded = new StringBuilder(end - start);
                }
                decoded.append(key.substring(start, i).toStringUtf8());
                start = i + 1;
            }
        }
        if (decoded == null) {
            return key.substring(start, end).toStringUtf8();
        }
        return decoded.append(key.substring(start, end).toStringUtf8()).toString();
    }

    public static short tenantIdLen(ByteString routeKey) {
        return toShort(routeKey.substring(SCHEMA_VER.size(), SCHEMA_VER.size() + Short.BYTES));
    }

    /** Return the UTF-8 byte count of the receiver or group, excluding the length suffix. */
    public static int receiverBytesLen(ByteString routeKey) {
        int length = Short.toUnsignedInt(toShort(routeKey.substring(routeKey.size() - Short.BYTES)));
        if (length == 0xFFFF && routeKey.endsWith(EXTENDED_LENGTH)) {
            int end = routeKey.size() - EXTENDED_LENGTH.size();
            length = toInt(routeKey.substring(end - Integer.BYTES, end));
            if (length <= 0xFFFF || length > end - Integer.BYTES) {
                throw new IllegalArgumentException("Invalid extended receiver length");
            }
        }
        return length;
    }

    /**
     * Return the byte offset of the receiver or group in the route key.
     *
     * @param routeKey the encoded route key
     * @param length the UTF-8 byte count returned by {@link #receiverBytesLen(ByteString)} for this key
     */
    public static int receiverStartIndex(ByteString routeKey, int length) {
        int suffixSize = length <= 0xFFFF ? Short.BYTES : Integer.BYTES + EXTENDED_LENGTH.size();
        return routeKey.size() - suffixSize - length;
    }

    static void drainCaches() {
        ROUTE_MATCHER_CACHE.cleanUp();
        ROUTE_DETAIL_CACHE.cleanUp();
    }

    static long routeMatcherCacheSize() {
        return ROUTE_MATCHER_CACHE.estimatedSize();
    }
}
