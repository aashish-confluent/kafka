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

import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.ssl.SslFactory;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.ssl.SSLEngine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SslHandshakeFailureTest {
    private static final int BUFFER_SIZE = 4 * 1024;

    private final Metrics serverMetrics = new Metrics();
    private final Metrics clientMetrics = new Metrics();
    private final AtomicBoolean failureInjected = new AtomicBoolean();
    private final AtomicReference<SslTransportLayer> serverTransportLayer = new AtomicReference<>();
    private Selector server;
    private Selector client;
    private ServerSocketChannel serverSocket;

    @AfterEach
    public void tearDown() throws IOException {
        if (client != null)
            client.close();
        if (server != null)
            server.close();
        if (serverSocket != null)
            serverSocket.close();
        serverMetrics.close();
        clientMetrics.close();
    }

    @Test
    public void testChannelClosedAfterErrorFromHandshakeTask() throws Exception {
        verifyChannelClosedAfterFailure(failingTaskTransportLayer(new OutOfMemoryError("injected by test")), true, 1, true);
    }

    @Test
    public void testChannelClosedAfterErrorFromHandshakeTaskWithoutMoreTraffic() throws Exception {
        verifyChannelClosedAfterFailure(failingTaskTransportLayer(new OutOfMemoryError("injected by test")), false, 1, true);
    }

    @Test
    public void testChannelClosedAfterRuntimeExceptionFromHandshakeTask() throws Exception {
        verifyChannelClosedAfterFailure(failingTaskTransportLayer(new IllegalStateException("injected by test")), false, 0, true);
    }

    @Test
    public void testChannelClosedAfterErrorFromHandshakeRead() throws Exception {
        AtomicBoolean tasksStarted = new AtomicBoolean();
        verifyChannelClosedAfterFailure((id, key, sslEngine, metadataRegistry) ->
            new SslTransportLayer(id, key, sslEngine, metadataRegistry) {
                @Override
                protected Runnable delegatedTask() {
                    Runnable task = super.delegatedTask();
                    if (task != null)
                        tasksStarted.set(true);
                    return task;
                }

                @Override
                protected int readFromSocketChannel() throws IOException {
                    if (tasksStarted.get() && failureInjected.compareAndSet(false, true))
                        throw new OutOfMemoryError("injected by test");
                    return super.readFromSocketChannel();
                }
            }, true, 1, true);
    }

    @Test
    public void testChannelClosedAfterErrorFromReadAfterHandshake() throws Exception {
        verifyChannelClosedAfterFailure((id, key, sslEngine, metadataRegistry) ->
            new SslTransportLayer(id, key, sslEngine, metadataRegistry) {
                @Override
                protected int readFromSocketChannel() throws IOException {
                    if (ready() && failureInjected.compareAndSet(false, true))
                        throw new OutOfMemoryError("injected by test");
                    return super.readFromSocketChannel();
                }
            }, true, 1, false);
    }

    private ServerTransportLayerFactory failingTaskTransportLayer(Throwable toThrow) {
        AtomicInteger tasksRun = new AtomicInteger();
        return (id, key, sslEngine, metadataRegistry) ->
            new SslTransportLayer(id, key, sslEngine, metadataRegistry) {
                @Override
                protected Runnable delegatedTask() {
                    Runnable task = super.delegatedTask();
                    if (task == null)
                        return null;
                    return () -> {
                        task.run();
                        if (tasksRun.incrementAndGet() == 2 && failureInjected.compareAndSet(false, true)) {
                            if (toThrow instanceof Error)
                                throw (Error) toThrow;
                            throw (RuntimeException) toThrow;
                        }
                    };
                }
            };
    }

    private interface ServerTransportLayerFactory {
        SslTransportLayer create(String id, SelectionKey key, SSLEngine sslEngine, ChannelMetadataRegistry metadataRegistry);
    }

    private void verifyChannelClosedAfterFailure(ServerTransportLayerFactory transportLayerFactory,
                                                 boolean trafficAfterFailure,
                                                 int expectedErrorsFromPoll,
                                                 boolean failureDuringHandshake) throws Exception {
        CertStores serverCertStores = new CertStores.Builder(true).cn("server").addHostName("localhost").build();
        CertStores clientCertStores = new CertStores.Builder(false).cn("client").addHostName("localhost").build();
        Map<String, Object> serverConfigs = serverCertStores.getTrustingConfig(clientCertStores);
        serverConfigs.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        serverConfigs.put(BrokerSecurityConfigs.SSL_PRINCIPAL_MAPPING_RULES_CONFIG, "DEFAULT");
        Map<String, Object> clientConfigs = clientCertStores.getTrustingConfig(serverCertStores);

        SslChannelBuilder serverChannelBuilder = new SslChannelBuilder(ConnectionMode.SERVER,
                ListenerName.forSecurityProtocol(SecurityProtocol.SSL), false) {
            @Override
            protected SslTransportLayer buildTransportLayer(SslFactory sslFactory, String id, SelectionKey key,
                                                            ChannelMetadataRegistry metadataRegistry) {
                SSLEngine sslEngine = sslFactory.createSslEngine(((SocketChannel) key.channel()).socket());
                SslTransportLayer transportLayer = transportLayerFactory.create(id, key, sslEngine, metadataRegistry);
                serverTransportLayer.compareAndSet(null, transportLayer);
                return transportLayer;
            }
        };
        serverChannelBuilder.configure(serverConfigs);
        SslChannelBuilder clientChannelBuilder = new SslChannelBuilder(ConnectionMode.CLIENT, null, false);
        clientChannelBuilder.configure(clientConfigs);

        serverSocket = ServerSocketChannel.open();
        serverSocket.bind(new InetSocketAddress("localhost", 0));
        server = new Selector(5000, serverMetrics, Time.SYSTEM, "server", serverChannelBuilder, new LogContext());
        client = new Selector(5000, clientMetrics, Time.SYSTEM, "client", clientChannelBuilder, new LogContext());

        client.connect("client-0", (InetSocketAddress) serverSocket.getLocalAddress(), BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
        SocketChannel accepted = serverSocket.accept();
        accepted.configureBlocking(false);
        server.register("server-0", accepted);

        int errorsFromPoll = 0;
        boolean sent = false;
        int received = 0;
        boolean handshakeCompleted = false;
        ChannelState closedState = null;
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            client.poll(10);
            try {
                server.poll(10);
            } catch (OutOfMemoryError e) {
                errorsFromPoll++;
                if (failureDuringHandshake) {
                    assertEquals("HANDSHAKE_FAILED", TestUtils.fieldValue(serverTransportLayer.get(), SslTransportLayer.class, "state").toString());
                    IllegalStateException handshakeAgain = assertThrows(IllegalStateException.class, () -> serverTransportLayer.get().handshake());
                    assertTrue(handshakeAgain.getMessage().contains("cannot continue its SSL handshake"), handshakeAgain.getMessage());
                }
                KafkaChannel failedChannel = server.channel("server-0");
                if (failedChannel != null && failedChannel.ready())
                    handshakeCompleted = true;
                long pollStartMs = System.currentTimeMillis();
                server.poll(5000);
                assertTrue(System.currentTimeMillis() - pollStartMs < 2000, "the next poll did not return quickly");
                closedState = server.disconnected().get("server-0");
                if (!trafficAfterFailure)
                    continue;
                client.connect("client-1", (InetSocketAddress) serverSocket.getLocalAddress(), BUFFER_SIZE, BUFFER_SIZE, NetworkTestUtils.CLIENT_INSTANCE_ID);
                SocketChannel second = serverSocket.accept();
                second.configureBlocking(false);
                server.register("server-1", second);
            }
            if (trafficAfterFailure && !sent && client.isChannelReady("client-0")) {
                client.send(new NetworkSend("client-0", ByteBufferSend.sizePrefixed(ByteBuffer.wrap("hello".getBytes()))));
                sent = true;
            }
            received += receivesFrom(server, "server-0");
            KafkaChannel channel = server.channel("server-0");
            if (channel != null && channel.ready())
                handshakeCompleted = true;
            ChannelState state = server.disconnected().get("server-0");
            if (state != null)
                closedState = state;
            if (channel == null || received > 0)
                break;
        }

        if (trafficAfterFailure)
            verifyTrafficAfterFailure(sent);

        assertTrue(failureInjected.get(), "the test did not inject the failure");
        assertEquals(expectedErrorsFromPoll, errorsFromPoll);
        assertEquals(!failureDuringHandshake, handshakeCompleted);
        assertEquals(0, received, "the request sent after the failure was received");
        assertNull(server.channel("server-0"), "the channel was not closed");
        assertNotNull(closedState, "the channel was not closed as a disconnect");
        assertEquals(failureDuringHandshake ? ChannelState.State.NOT_CONNECTED : ChannelState.State.READY, closedState.state());
    }

    private void verifyTrafficAfterFailure(boolean helloSent) throws IOException {
        boolean helloFlushed = !helloSent;
        boolean pingSent = false;
        boolean pongSent = false;
        boolean roundTrip = false;
        int receivedFromFailedChannel = 0;
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline && !(helloFlushed && roundTrip)) {
            client.poll(10);
            server.poll(10);
            if (!helloFlushed)
                helloFlushed = client.completedSends().stream().anyMatch(send -> send.destinationId().equals("client-0"))
                    || client.disconnected().containsKey("client-0");
            for (NetworkReceive receive : server.completedReceives()) {
                if (receive.source().equals("server-0")) {
                    receivedFromFailedChannel++;
                } else if (receive.source().equals("server-1") && !pongSent) {
                    server.send(new NetworkSend("server-1", ByteBufferSend.sizePrefixed(ByteBuffer.wrap("pong".getBytes()))));
                    pongSent = true;
                }
            }
            if (!pingSent && client.isChannelReady("client-1")) {
                client.send(new NetworkSend("client-1", ByteBufferSend.sizePrefixed(ByteBuffer.wrap("ping".getBytes()))));
                pingSent = true;
            }
            if (client.completedReceives().stream().anyMatch(receive -> receive.source().equals("client-1")))
                roundTrip = true;
        }
        assertTrue(helloFlushed, "the request sent after the failure was not flushed");
        assertTrue(roundTrip, "a new connection did not complete a round trip after the failure");
        assertEquals(0, receivedFromFailedChannel, "the request sent after the failure was received");
    }

    private static int receivesFrom(Selector selector, String source) {
        return (int) selector.completedReceives().stream().filter(receive -> receive.source().equals(source)).count();
    }
}
