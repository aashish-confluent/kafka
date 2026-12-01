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

package org.apache.kafka.common.protocol;

import org.apache.kafka.common.protocol.types.RawTaggedField;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * A {@link ByteBufferAccessor} for parsing requests, which limits the size of each unknown tagged field
 * and the total number of unknown tagged fields read through it.
 */
public class RequestByteBufferAccessor extends ByteBufferAccessor {
    private final int maxUnknownTaggedFieldSize;
    private final int maxUnknownTaggedFields;
    private int numUnknownTaggedFields = 0;

    public RequestByteBufferAccessor(ByteBuffer buf) {
        super(buf);
        this.maxUnknownTaggedFieldSize = MessageUtil.maxUnknownTaggedFieldSize();
        this.maxUnknownTaggedFields = MessageUtil.maxUnknownTaggedFields();
    }

    @Override
    public List<RawTaggedField> readUnknownTaggedField(List<RawTaggedField> unknowns, int tag, int size) {
        if (size > maxUnknownTaggedFieldSize) {
            throw new RuntimeException("Tried to read an unknown tagged field of " + size + " bytes, which exceeds " +
                "the maximum allowed size of " + maxUnknownTaggedFieldSize + " bytes.");
        }
        if (++numUnknownTaggedFields > maxUnknownTaggedFields) {
            throw new RuntimeException("Tried to read more than the maximum allowed count of " +
                maxUnknownTaggedFields + " unknown tagged fields.");
        }
        return super.readUnknownTaggedField(unknowns, tag, size);
    }
}
