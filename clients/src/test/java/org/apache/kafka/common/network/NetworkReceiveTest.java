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
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ScatteringByteChannel;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class NetworkReceiveTest {

    @Test
    public void testBytesRead() throws IOException {
        NetworkReceive receive = new NetworkReceive(128, "0");
        assertEquals(0, receive.bytesRead());

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().putInt(128);
            return 4;
        }).thenReturn(0);

        assertEquals(4, receive.readFrom(channel));
        assertEquals(4, receive.bytesRead());
        assertFalse(receive.complete());

        Mockito.reset(channel);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().put(TestUtils.randomBytes(64));
            return 64;
        });

        assertEquals(64, receive.readFrom(channel));
        assertEquals(68, receive.bytesRead());
        assertFalse(receive.complete());

        Mockito.reset(channel);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().put(TestUtils.randomBytes(64));
            return 64;
        });

        assertEquals(64, receive.readFrom(channel));
        assertEquals(132, receive.bytesRead());
        assertTrue(receive.complete());
    }

    @Test
    public void testRequiredMemoryAmountKnownWhenNotSet() {
        NetworkReceive receive = new NetworkReceive("0");
        assertFalse(receive.requiredMemoryAmountKnown(), "Memory amount should not be known before read.");
    }

    @Test
    public void testRequiredMemoryAmountKnownWhenSet() throws IOException {
        NetworkReceive receive = new NetworkReceive(128, "0");

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().putInt(64);
            return 4;
        });

        receive.readFrom(channel);
        assertTrue(receive.requiredMemoryAmountKnown(), "Memory amount should be known after read.");
    }

    @Test
    public void testSizeWithPredefineBuffer() {
        int payloadSize = 8;
        int expectedTotalSize = 4 + payloadSize; // 4 bytes for size buffer + payload size

        ByteBuffer payloadBuffer = ByteBuffer.allocate(payloadSize);
        IntStream.range(0, payloadSize).forEach(i -> payloadBuffer.put((byte) i));

        NetworkReceive networkReceive = new NetworkReceive("0", payloadBuffer);
        assertEquals(expectedTotalSize, networkReceive.size(), "The total size should be the sum of the size buffer and payload.");
    }

    @Test
    public void testSizeAfterRead() throws IOException {
        int payloadSize = 32;
        int expectedTotalSize = 4 + payloadSize; // 4 bytes for size buffer + payload size
        NetworkReceive receive = new NetworkReceive(128, "0");

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().putInt(payloadSize);
            return 4;
        });

        receive.readFrom(channel);
        assertEquals(expectedTotalSize, receive.size(), "The total size should be the sum of the size buffer and receive size.");
    }

    @Test
    public void testEarlyRejectionForBoundedRequest() throws IOException {
        int boundedRequestMaxBytes = 1000;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = boundedRequestMaxBytes + 1;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else if (call == 1) {
                buf.putShort(ApiKeys.LIST_OFFSETS.id);
                buf.putShort((short) 0);
                return 4;
            }
            return 0;
        });

        assertThrows(InvalidReceiveException.class, () -> receive.readFrom(channel));
    }

    @Test
    public void testNoAllocationAfterBoundedRequestRejection() throws IOException {
        int boundedRequestMaxBytes = 1000;
        int requestSize = boundedRequestMaxBytes + 1;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, Set.of(ApiKeys.LIST_OFFSETS.id), boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else if (call == 1) {
                buf.putShort(ApiKeys.LIST_OFFSETS.id);
                buf.putShort((short) 0);
                return 4;
            } else {
                byte[] data = TestUtils.randomBytes(buf.remaining());
                buf.put(data);
                return data.length;
            }
        });

        assertThrows(InvalidReceiveException.class, () -> receive.readFrom(channel));
        assertEquals(0, receive.readFrom(channel));
        assertFalse(receive.memoryAllocated());
        assertFalse(receive.complete());
    }

    @Test
    public void testRequestWithinBoundedRequestLimitSkipsApiHeaderPhase() throws IOException {
        int boundedRequestMaxBytes = 1000;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = 100;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else {
                byte[] data = TestUtils.randomBytes(buf.remaining());
                buf.put(data);
                return data.length;
            }
        });

        receive.readFrom(channel);
        assertTrue(receive.complete());
        assertEquals(requestSize, receive.payload().limit());
    }

    @Test
    public void testOversizedNonBoundedRequestAllowed() throws IOException {
        int boundedRequestMaxBytes = 1000;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = boundedRequestMaxBytes + 1;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else if (call == 1) {
                buf.putShort(ApiKeys.FETCH.id);
                buf.putShort((short) 0);
                return 4;
            } else {
                byte[] remaining = TestUtils.randomBytes(buf.remaining());
                buf.put(remaining);
                return remaining.length;
            }
        });

        receive.readFrom(channel);
        assertTrue(receive.complete());

        ByteBuffer payload = receive.payload();
        payload.rewind();
        assertEquals(ApiKeys.FETCH.id, payload.getShort());
    }

    @Test
    public void testGlobalMaxSizeStillApplies() throws IOException {
        int globalMax = 50;
        int boundedRequestMaxBytes = 1000;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = globalMax + 1;
        NetworkReceive receive = new NetworkReceive(globalMax, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().putInt(requestSize);
            return 4;
        });

        assertThrows(InvalidReceiveException.class, () -> receive.readFrom(channel));
    }

    @Test
    public void testEmptyPayloadSkipsApiCheck() throws IOException {
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, 100);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            bufferCaptor.getValue().putInt(0);
            return 4;
        });

        receive.readFrom(channel);
        assertTrue(receive.complete());
    }

    @Test
    public void testSmallPayloadSkipsApiCheck() throws IOException {
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = 2;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, 1);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else {
                byte[] data = TestUtils.randomBytes(buf.remaining());
                buf.put(data);
                return data.length;
            }
        });

        receive.readFrom(channel);
        receive.readFrom(channel);
        assertTrue(receive.complete());
        assertEquals(requestSize, receive.payload().limit());
    }

    @Test
    public void testNoBoundedRequestLimitNoOverhead() throws IOException {
        int requestSize = 100;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, Set.of(), NetworkReceive.UNLIMITED);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else {
                byte[] data = TestUtils.randomBytes(buf.remaining());
                buf.put(data);
                return data.length;
            }
        });

        receive.readFrom(channel);
        assertTrue(receive.complete());
        assertEquals(requestSize, receive.payload().limit());
    }

    @Test
    public void testBytesReadWithApiHeader() throws IOException {
        int boundedRequestMaxBytes = 1000;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = boundedRequestMaxBytes + 1;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else if (call == 1) {
                return 0;
            } else if (call == 2) {
                buf.putShort(ApiKeys.FETCH.id);
                buf.putShort((short) 0);
                return 4;
            } else if (call == 3) {
                return 0;
            } else {
                byte[] remaining = TestUtils.randomBytes(buf.remaining());
                buf.put(remaining);
                return remaining.length;
            }
        });

        receive.readFrom(channel);
        assertFalse(receive.complete());
        assertEquals(4, receive.bytesRead());

        receive.readFrom(channel);
        assertFalse(receive.complete());

        receive.readFrom(channel);
        assertTrue(receive.complete());
        assertEquals(4 + requestSize, receive.size());
    }

    @Test
    public void testPartialSizeRead() throws IOException {
        NetworkReceive receive = new NetworkReceive(128, "0");

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putShort((short) 0);
                return 2;
            } else if (call == 1) {
                buf.putShort((short) 100);
                return 2;
            } else {
                byte[] data = TestUtils.randomBytes(buf.remaining());
                buf.put(data);
                return data.length;
            }
        });

        receive.readFrom(channel);
        assertFalse(receive.requiredMemoryAmountKnown(),
            "Size buffer is partially read; requestedBufferSize must not be set yet");
        assertFalse(receive.complete());

        receive.readFrom(channel);
        assertTrue(receive.complete());
        assertEquals(100, receive.payload().limit());
    }

    @Test
    public void testPartialApiHeaderRead() throws IOException {
        int boundedRequestMaxBytes = 1000;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        int requestSize = boundedRequestMaxBytes + 1;
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            ByteBuffer buf = bufferCaptor.getValue();
            int call = callCount.getAndIncrement();
            if (call == 0) {
                buf.putInt(requestSize);
                return 4;
            } else if (call == 1) {
                buf.putShort(ApiKeys.LIST_OFFSETS.id);
                return 2;
            } else if (call == 2) {
                buf.putShort((short) 0);
                return 2;
            }
            return 0;
        });

        receive.readFrom(channel);
        assertFalse(receive.complete());

        assertThrows(InvalidReceiveException.class, () -> receive.readFrom(channel));
    }

    @Test
    public void testEofDuringSizeRead() throws IOException {
        NetworkReceive receive = new NetworkReceive(128, "0");

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);
        Mockito.when(channel.read(Mockito.any(ByteBuffer.class))).thenReturn(-1);

        assertThrows(EOFException.class, () -> receive.readFrom(channel));
    }

    @Test
    public void testEofDuringApiHeaderRead() throws IOException {
        int boundedRequestMaxBytes = 50;
        Set<Short> boundedRequestApiKeys = Set.of(ApiKeys.LIST_OFFSETS.id);
        NetworkReceive receive = new NetworkReceive(NetworkReceive.UNLIMITED, "0",
            MemoryPool.NONE, boundedRequestApiKeys, boundedRequestMaxBytes);

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            int call = callCount.getAndIncrement();
            if (call == 0) {
                bufferCaptor.getValue().putInt(100);
                return 4;
            }
            return -1;
        });

        assertThrows(EOFException.class, () -> receive.readFrom(channel));
    }

    @Test
    public void testEofDuringPayloadRead() throws IOException {
        NetworkReceive receive = new NetworkReceive(128, "0");

        ScatteringByteChannel channel = Mockito.mock(ScatteringByteChannel.class);

        AtomicInteger callCount = new AtomicInteger(0);
        ArgumentCaptor<ByteBuffer> bufferCaptor = ArgumentCaptor.forClass(ByteBuffer.class);
        Mockito.when(channel.read(bufferCaptor.capture())).thenAnswer(invocation -> {
            int call = callCount.getAndIncrement();
            if (call == 0) {
                bufferCaptor.getValue().putInt(2);
                return 4;
            }
            return -1;
        });

        assertThrows(EOFException.class, () -> receive.readFrom(channel));
    }
}
