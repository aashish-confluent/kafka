/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.server;

import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.config.ServerConfigs;

import org.junit.jupiter.api.AfterEach;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class MessageMaxUnknownTaggedFieldsIntegrationTest {

    @AfterEach
    public void tearDown() {
        MessageUtil.setMaxUnknownTaggedFieldSize(MessageUtil.MAX_UNKNOWN_TAGGED_FIELD_SIZE);
        MessageUtil.setMaxUnknownTaggedFields(MessageUtil.MAX_UNKNOWN_TAGGED_FIELDS);
    }

    @ClusterTest(types = {Type.KRAFT, Type.CO_KRAFT})
    public void testDefaultUnknownTaggedFieldLimits() {
        assertEquals(MessageUtil.MAX_UNKNOWN_TAGGED_FIELD_SIZE, MessageUtil.maxUnknownTaggedFieldSize());
        assertEquals(MessageUtil.MAX_UNKNOWN_TAGGED_FIELDS, MessageUtil.maxUnknownTaggedFields());
    }

    @ClusterTest(
        types = {Type.KRAFT, Type.CO_KRAFT},
        serverProperties = {
            @ClusterConfigProperty(key = ServerConfigs.MESSAGE_MAX_UNKNOWN_TAGGED_FIELD_SIZE_CONFIG, value = "2048"),
            @ClusterConfigProperty(key = ServerConfigs.MESSAGE_MAX_UNKNOWN_TAGGED_FIELDS_CONFIG, value = "5000")
        }
    )
    public void testUnknownTaggedFieldLimitsFromServerProperties() {
        assertEquals(2048, MessageUtil.maxUnknownTaggedFieldSize());
        assertEquals(5000, MessageUtil.maxUnknownTaggedFields());
    }
}
