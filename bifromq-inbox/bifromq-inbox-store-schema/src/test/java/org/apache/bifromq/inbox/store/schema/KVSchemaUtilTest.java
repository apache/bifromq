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

package org.apache.bifromq.inbox.store.schema;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.google.protobuf.ByteString;
import java.util.HexFormat;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class KVSchemaUtilTest {
    @Test
    public void existingInboxKeyBytes() {
        assertEquals(KVSchemaUtil.inboxInstanceStartKey("t", "a", 1),
            ByteString.copyFrom(HexFormat.of().parseHex("01000174610001610000000000000001")));
    }

    @DataProvider
    public Object[][] inboxLengths() {
        return new Object[][] {
                {32767, "7fff"},
                {32768, "8000"},
                {65535, "ffff"},
                {65536, "ffffff00010000"},
                {70000, "ffffff00011170"}
        };
    }

    @Test(dataProvider = "inboxLengths")
    public void inboxLengthPrefix(int bytes, String lengthHex) {
        String inboxId = "界" + "a".repeat(bytes - 3);
        ByteString expected = KVSchemaUtil.inboxBucketStartKeyPrefix("t", inboxId)
            .concat(ByteString.copyFrom(HexFormat.of().parseHex(lengthHex)))
            .concat(ByteString.copyFromUtf8(inboxId));
        ByteString key = KVSchemaUtil.inboxInstanceStartKey("t", inboxId, 7);
        assertEquals(KVSchemaUtil.parseInboxStartKeyPrefix(key), expected);
        assertFalse(KVSchemaUtil.isInboxInstanceKey(expected));
        assertTrue(KVSchemaUtil.isInboxInstanceStartKey(key));
        assertTrue(KVSchemaUtil.isInboxInstanceKey(key));
        for (ByteString msg : new ByteString[] {KVSchemaUtil.qos0MsgKey(key, 1), KVSchemaUtil.bufferedMsgKey(key, 1)}) {
            assertFalse(KVSchemaUtil.isInboxInstanceStartKey(msg));
            assertTrue(KVSchemaUtil.isInboxInstanceKey(msg));
            assertEquals(KVSchemaUtil.parseInboxInstanceStartKeyPrefix(msg), key);
            assertEquals(KVSchemaUtil.parseSeq(key, msg), 1L);
        }
    }

    @Test(dataProvider = "inboxLengths")
    public void partialRangeBoundaryIsNotAnInboxInstance(int bytes, String lengthHex) {
        String inboxId = "a".repeat(bytes);
        ByteString key = KVSchemaUtil.inboxInstanceStartKey("t", inboxId, 7);
        int headerEnd = KVSchemaUtil.inboxBucketStartKeyPrefix("t", inboxId).size() + lengthHex.length() / 2;
        for (int end = 0; end <= headerEnd; end++) {
            assertPartialKey(key.substring(0, end));
        }
        assertPartialKey(key.substring(0, headerEnd + bytes - 1));
        assertPartialKey(key.substring(0, key.size() - 1));
    }

    private static void assertPartialKey(ByteString key) {
        assertFalse(KVSchemaUtil.isInboxInstanceKey(key));
        assertFalse(KVSchemaUtil.isInboxInstanceStartKey(key));
    }

    @Test
    public void buildAndParse() {
        String tenantId = "tenantA";
        String inboxId = "inboxA";
        long incarnation = System.nanoTime();
        ByteString tenantPrefix = KVSchemaUtil.tenantBeginKeyPrefix(tenantId);
        ByteString inboxPrefix = KVSchemaUtil.inboxStartKeyPrefix(tenantId, inboxId);
        ByteString inboxBucketPrefix = KVSchemaUtil.inboxBucketStartKeyPrefix(tenantId, inboxId);
        ByteString inboxKeyPrefix = KVSchemaUtil.inboxInstanceStartKey(tenantId, inboxId, incarnation);
        ByteString qos0MsgKey = KVSchemaUtil.qos0MsgKey(inboxKeyPrefix, 1);
        ByteString bufferMsgKey = KVSchemaUtil.bufferedMsgKey(inboxKeyPrefix, 1);

        assertFalse(KVSchemaUtil.isInboxInstanceKey(tenantPrefix));
        assertFalse(KVSchemaUtil.isInboxInstanceKey(inboxPrefix));
        assertTrue(KVSchemaUtil.isInboxInstanceKey(inboxKeyPrefix));
        assertTrue(KVSchemaUtil.isInboxInstanceKey(qos0MsgKey));
        assertTrue(KVSchemaUtil.isInboxInstanceKey(bufferMsgKey));

        assertTrue(inboxPrefix.startsWith(tenantPrefix));
        assertTrue(inboxKeyPrefix.startsWith(inboxPrefix));

        assertEquals(KVSchemaUtil.parseTenantId(tenantPrefix), tenantId);
        assertEquals(KVSchemaUtil.parseTenantId(inboxPrefix), tenantId);
        assertEquals(KVSchemaUtil.parseTenantId(inboxKeyPrefix), tenantId);

        assertEquals(KVSchemaUtil.parseInboxBucketPrefix(inboxPrefix), inboxBucketPrefix);
        assertEquals(KVSchemaUtil.parseInboxBucketPrefix(inboxKeyPrefix), inboxBucketPrefix);

        assertTrue(KVSchemaUtil.isInboxInstanceStartKey(inboxKeyPrefix));

        assertEquals(KVSchemaUtil.parseSeq(inboxKeyPrefix, qos0MsgKey), 1);
        assertEquals(KVSchemaUtil.parseTenantId(qos0MsgKey), tenantId);
        assertEquals(KVSchemaUtil.parseInboxInstanceStartKeyPrefix(qos0MsgKey), inboxKeyPrefix);

        assertEquals(KVSchemaUtil.parseSeq(inboxKeyPrefix, bufferMsgKey), 1);
        assertEquals(KVSchemaUtil.parseTenantId(bufferMsgKey), tenantId);
        assertEquals(KVSchemaUtil.parseInboxInstanceStartKeyPrefix(bufferMsgKey), inboxKeyPrefix);
    }
}
