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
package org.apache.kafka.common.network;

import org.apache.kafka.common.memory.MemoryPool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ScatteringByteChannel;
import java.util.Set;

/**
 * A size delimited Receive that consists of a 4 byte network-ordered size N followed by N bytes of content
 */
public class NetworkReceive implements Receive {

    public static final String UNKNOWN_SOURCE = "";
    public static final int UNLIMITED = -1;
    private static final Logger log = LoggerFactory.getLogger(NetworkReceive.class);
    private static final ByteBuffer EMPTY_BUFFER = ByteBuffer.allocate(0);

    private final String source;
    private final ByteBuffer size;
    private final int maxSize;
    private final MemoryPool memoryPool;
    private final Set<Short> boundedRequestApiKeys;
    private final int boundedRequestMaxBytes;
    private int requestedBufferSize = -1;
    private ByteBuffer buffer;
    private ByteBuffer apiHeader;


    public NetworkReceive(String source, ByteBuffer buffer) {
        this(UNLIMITED, source);
        this.buffer = buffer;
    }

    public NetworkReceive(String source) {
        this(UNLIMITED, source);
    }

    public NetworkReceive(int maxSize, String source) {
        this(maxSize, source, MemoryPool.NONE);
    }

    public NetworkReceive(int maxSize, String source, MemoryPool memoryPool) {
        this(maxSize, source, memoryPool, Set.of(), UNLIMITED);
    }

    public NetworkReceive(int maxSize, String source, MemoryPool memoryPool,
                          Set<Short> boundedRequestApiKeys, int boundedRequestMaxBytes) {
        this.source = source;
        this.size = ByteBuffer.allocate(4);
        this.buffer = null;
        this.apiHeader = EMPTY_BUFFER;
        this.maxSize = maxSize;
        this.memoryPool = memoryPool;
        this.boundedRequestApiKeys = boundedRequestApiKeys;
        this.boundedRequestMaxBytes = boundedRequestMaxBytes;
    }

    public NetworkReceive() {
        this(UNKNOWN_SOURCE);
    }

    @Override
    public String source() {
        return source;
    }

    @Override
    public boolean complete() {
        return !size.hasRemaining() && buffer != null && !buffer.hasRemaining();
    }

    public long readFrom(ScatteringByteChannel channel) throws IOException {
        int read = 0;
        read += readSize(channel);
        read += readApiHeader(channel);
        allocatePayloadIfReady();
        read += readPayload(channel);
        return read;
    }

    private int readSize(ScatteringByteChannel channel) throws IOException {
        if (!size.hasRemaining())
            return 0;
        int bytesRead = channel.read(size);
        if (bytesRead < 0)
            throw new EOFException();
        if (!size.hasRemaining()) {
            size.rewind();
            int receiveSize = size.getInt();
            if (receiveSize < 0)
                throw new InvalidReceiveException("Invalid receive (size = " + receiveSize + ")");
            if (maxSize != UNLIMITED && receiveSize > maxSize)
                throw new InvalidReceiveException("Invalid receive (size = " + receiveSize + " larger than " + maxSize + ")");
            requestedBufferSize = receiveSize; // may be 0 for some payloads (SASL)
            if (receiveSize == 0)
                buffer = EMPTY_BUFFER;
            else if (boundedRequestMaxBytes != UNLIMITED && receiveSize > boundedRequestMaxBytes && receiveSize >= 4)
                apiHeader = ByteBuffer.allocate(4);
        }
        return bytesRead;
    }

    private int readApiHeader(ScatteringByteChannel channel) throws IOException {
        if (!apiHeader.hasRemaining())
            return 0;
        int bytesRead = channel.read(apiHeader);
        if (bytesRead < 0)
            throw new EOFException();
        if (!apiHeader.hasRemaining()) {
            short apiKeyId = apiHeader.getShort(0);
            if (boundedRequestApiKeys.contains(apiKeyId)) {
                int receiveSize = requestedBufferSize;
                requestedBufferSize = -1;
                throw new InvalidReceiveException("Invalid receive (size = " + receiveSize + " for api key " + apiKeyId +
                    " larger than " + boundedRequestMaxBytes + ")");
            }
        }
        return bytesRead;
    }

    private void allocatePayloadIfReady() {
        if (buffer != null || requestedBufferSize == -1 || apiHeader.hasRemaining())
            return;
        buffer = memoryPool.tryAllocate(requestedBufferSize);
        if (buffer == null) {
            log.trace("Broker low on memory - could not allocate buffer of size {} for source {}", requestedBufferSize, source);
        } else {
            apiHeader.rewind();
            buffer.put(apiHeader);
        }
    }

    private int readPayload(ScatteringByteChannel channel) throws IOException {
        if (buffer == null || !buffer.hasRemaining())
            return 0;
        int bytesRead = channel.read(buffer);
        if (bytesRead < 0)
            throw new EOFException();
        return bytesRead;
    }

    @Override
    public boolean requiredMemoryAmountKnown() {
        return requestedBufferSize != -1;
    }

    @Override
    public boolean memoryAllocated() {
        return buffer != null;
    }


    @Override
    public void close() throws IOException {
        if (buffer != null && buffer != EMPTY_BUFFER) {
            memoryPool.release(buffer);
            buffer = null;
        }
    }

    public ByteBuffer payload() {
        return this.buffer;
    }

    public int bytesRead() {
        if (buffer == null)
            return size.position() + apiHeader.position();
        return buffer.position() + size.position();
    }

    /**
     * Returns the total size of the receive including payload and size buffer
     * for use in metrics. This is consistent with {@link NetworkSend#size()}
     */
    public int size() {
        return payload().limit() + size.limit();
    }

}
