/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.qpid.protonj2.client.impl;

import static org.hamcrest.Matchers.any;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.qpid.protonj2.client.Client;
import org.apache.qpid.protonj2.client.Connection;
import org.apache.qpid.protonj2.client.ConnectionOptions;
import org.apache.qpid.protonj2.client.Message;
import org.apache.qpid.protonj2.client.Receiver;
import org.apache.qpid.protonj2.client.Sender;
import org.apache.qpid.protonj2.client.SenderOptions;
import org.apache.qpid.protonj2.client.Session;
import org.apache.qpid.protonj2.client.SessionOptions;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionSecurityException;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionSecuritySaslException;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.exceptions.ClientIllegalStateException;
import org.apache.qpid.protonj2.client.test.ImperativeClientTestCase;
import org.apache.qpid.protonj2.client.test.Wait;
import org.apache.qpid.protonj2.client.util.StopWatch;
import org.apache.qpid.protonj2.test.driver.ProtonTestServer;
import org.apache.qpid.protonj2.types.security.SaslCode;
import org.apache.qpid.protonj2.types.transport.AmqpError;
import org.apache.qpid.protonj2.types.transport.ConnectionError;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test client implementation of basic connection recovery and its configuration.
 */
@Timeout(30)
public class ReconnectTest extends ImperativeClientTestCase {

    @Test
    public void testConnectionNotifiesReconnectionLifecycleEvents() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().withContainerId(any(String.class)).respond();
            firstPeer.shutdownAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().withContainerId(any(String.class)).respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch connected = new CountDownLatch(1);
            final CountDownLatch disconnected = new CountDownLatch(1);
            final CountDownLatch reconnected = new CountDownLatch(1);
            final CountDownLatch failed = new CountDownLatch(1);

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().maxReconnectAttempts(5);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.connectedHandler((connection, context) -> {
                connected.countDown();
            });
            options.interruptedHandler((connection, context) -> {
                disconnected.countDown();
            });
            options.reconnectedHandler((connection, context) -> {
                reconnected.countDown();
            });
            options.disconnectedHandler((connection, context) -> {
                failed.countDown();
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            firstPeer.waitForScriptToComplete();

            connection.openFuture().get();

            finalPeer.waitForScriptToComplete();
            finalPeer.expectBegin().respond();
            finalPeer.expectEnd().respond();
            finalPeer.shutdownAfterLastHandler(10);

            Session session = connection.openSession().openFuture().get();

            session.close();

            finalPeer.waitForScriptToComplete();

            assertTrue(connected.await(5, TimeUnit.SECONDS));
            assertTrue(disconnected.await(5, TimeUnit.SECONDS));
            assertTrue(reconnected.await(5, TimeUnit.SECONDS));
            assertTrue(failed.await(20, TimeUnit.SECONDS));

            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testConnectThrowsSecurityViolationOnFailureSaslAuth() throws Exception {
        doTestConnectThrowsSecurityViolationOnFailureSaslExchange(SaslCode.AUTH.byteValue());
    }

    @Test
    public void testConnectThrowsSecurityViolationOnFailureSaslSys() throws Exception {
        doTestConnectThrowsSecurityViolationOnFailureSaslExchange(SaslCode.SYS.byteValue());
    }

    @Test
    public void testConnectThrowsSecurityViolationOnFailureSaslSysPerm() throws Exception {
        doTestConnectThrowsSecurityViolationOnFailureSaslExchange(SaslCode.SYS_PERM.byteValue());
    }

    private void doTestConnectThrowsSecurityViolationOnFailureSaslExchange(byte saslCode) throws Exception {
        try (ProtonTestServer peer = new ProtonTestServer()) {
            peer.expectFailingSASLPlainConnect(saslCode);
            peer.dropAfterLastHandler(10);
            peer.start();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.user("test");
            options.password("pass");

            URI remoteURI = peer.getServerURI();

            Client container = Client.create();
            Connection connection = container.connect(remoteURI.getHost(), remoteURI.getPort(), options);

            try {
                connection.openFuture().get();
            } catch (ExecutionException exe) {
                assertTrue(exe.getCause() instanceof ClientConnectionSecuritySaslException);
            }

            connection.close();

            peer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testReconnectStopsAfterSaslAuthFailure() throws Exception {
        testReconnectStopsAfterSaslPermFailure(SaslCode.AUTH.byteValue());
    }

    @Test
    public void testReconnectStopsAfterSaslSysFailure() throws Exception {
        testReconnectStopsAfterSaslPermFailure(SaslCode.SYS.byteValue());
    }

    @Test
    public void testReconnectStopsAfterSaslPermFailure() throws Exception {
        testReconnectStopsAfterSaslPermFailure(SaslCode.SYS_PERM.byteValue());
    }

    private void testReconnectStopsAfterSaslPermFailure(byte saslCode) throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer secondPeer = new ProtonTestServer();
             ProtonTestServer thirdPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.dropAfterLastHandler();
            firstPeer.start();

            secondPeer.expectSASLAnonymousConnect();
            secondPeer.expectOpen();
            secondPeer.dropAfterLastHandler();
            secondPeer.start();

            thirdPeer.expectFailingSASLPlainConnect(saslCode);
            thirdPeer.dropAfterLastHandler();
            thirdPeer.start();

            final CountDownLatch connected = new CountDownLatch(1);
            final CountDownLatch disconnected = new CountDownLatch(1);
            final CountDownLatch reconnected = new CountDownLatch(1);
            final CountDownLatch failed = new CountDownLatch(1);

            final URI firstURI = firstPeer.getServerURI();
            final URI secondURI = secondPeer.getServerURI();
            final URI thirdURI = thirdPeer.getServerURI();

            Client container = Client.create();
            ConnectionOptions options = new ConnectionOptions();
            options.user("test");
            options.password("pass");
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(secondURI.getHost(), secondURI.getPort())
                                      .addReconnectLocation(thirdURI.getHost(), thirdURI.getPort());
            options.connectedHandler((connection, context) -> {
                connected.countDown();
            });
            options.interruptedHandler((connection, context) -> {
                disconnected.countDown();
            });
            options.reconnectedHandler((connection, context) -> {
                reconnected.countDown();  // This one should not be triggered
            });
            options.disconnectedHandler((connection, context) -> {
                failed.countDown();
            });

            Connection connection = container.connect(firstURI.getHost(), firstURI.getPort(), options);

            connection.openFuture().get();

            firstPeer.waitForScriptToComplete(6, TimeUnit.SECONDS);
            secondPeer.waitForScriptToComplete(6, TimeUnit.SECONDS);
            thirdPeer.waitForScriptToComplete(6, TimeUnit.SECONDS);

            // Should connect, then fail and attempt to connect to second and third before stopping
            assertTrue(connected.await(5, TimeUnit.SECONDS));
            assertTrue(disconnected.await(5, TimeUnit.SECONDS));
            assertTrue(failed.await(20, TimeUnit.SECONDS));
            assertEquals(1, reconnected.getCount());

            connection.close();

            thirdPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConnectHandlesSaslTempFailureAndReconnects() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectFailingSASLPlainConnect(SaslCode.SYS_TEMP.byteValue());
            firstPeer.dropAfterLastHandler();
            firstPeer.start();

            finalPeer.expectSASLPlainConnect("test", "pass");
            finalPeer.expectOpen().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch connected = new CountDownLatch(1);
            final AtomicReference<String> connectedHost = new AtomicReference<>();
            final AtomicReference<Integer> connectedPort = new AtomicReference<>();

            ConnectionOptions options = new ConnectionOptions();
            options.user("test");
            options.password("pass");
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.connectedHandler((connection, event) -> {
                connectedHost.set(event.host());
                connectedPort.set(event.port());
                connected.countDown();
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            firstPeer.waitForScriptToComplete();

            connection.openFuture().get();

            assertTrue(connected.await(5, TimeUnit.SECONDS));

            // Should never have connected and exchanged Open performatives with first peer
            // so we won't have had a connection established event there.
            assertEquals(backupURI.getHost(), connectedHost.get());
            assertEquals(backupURI.getPort(), connectedPort.get());

            finalPeer.waitForScriptToComplete();

            finalPeer.expectClose().respond();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testConnectThrowsSecurityViolationOnFailureFromOpen() throws Exception {
        try (ProtonTestServer peer = new ProtonTestServer()) {
            peer.expectSASLAnonymousConnect();
            peer.expectOpen().reject(AmqpError.UNAUTHORIZED_ACCESS.toString(), "Anonymous connections not allowed");
            peer.expectBegin().optional();  // Could arrive if remote open response not processed in time
            peer.expectClose();
            peer.start();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);

            URI remoteURI = peer.getServerURI();

            Client container = Client.create();
            Connection connection = container.connect(remoteURI.getHost(), remoteURI.getPort(), options);

            try {
                connection.openFuture().get();
            } catch (ExecutionException exe) {
                // Possible based on time of rejecting open arrival.
                assertTrue(exe.getCause() instanceof ClientConnectionSecurityException);
            }

            try {
                connection.defaultSession().openFuture().get();
                fail("Should fail connection since remote rejected open with auth error");
            } catch (ClientConnectionSecurityException cliEx) {
            } catch (ExecutionException exe) {
                assertTrue(exe.getCause() instanceof ClientConnectionSecurityException);
            }

            connection.close();

            try {
                connection.defaultSession();
                fail("Should fail as illegal state as connection was closed.");
            } catch (ClientIllegalStateException exe) {
            }

            peer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testReconnectHandlesDropThenRejectionCloseAfterConnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
            ProtonTestServer secondPeer = new ProtonTestServer();
            ProtonTestServer thirdPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.start();

           secondPeer.expectSASLAnonymousConnect();
           secondPeer.expectOpen().reject(AmqpError.INVALID_FIELD.toString(), "Connection configuration has invalid field");
           secondPeer.expectClose();
           secondPeer.start();

           thirdPeer.expectSASLAnonymousConnect();
           thirdPeer.expectOpen().respond();
           thirdPeer.start();

           final CountDownLatch connected = new CountDownLatch(1);
           final CountDownLatch disconnected = new CountDownLatch(2);
           final CountDownLatch reconnected = new CountDownLatch(2);
           final CountDownLatch failed = new CountDownLatch(1);

           final URI firstURI = firstPeer.getServerURI();
           final URI secondURI = secondPeer.getServerURI();
           final URI thirdURI = thirdPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(secondURI.getHost(), secondURI.getPort())
                                     .addReconnectLocation(thirdURI.getHost(), thirdURI.getPort());
           options.connectedHandler((connection, context) -> {
               connected.countDown();
           });
           options.interruptedHandler((connection, context) -> {
               disconnected.countDown();
           });
           options.reconnectedHandler((connection, context) -> {
               reconnected.countDown();
           });
           options.disconnectedHandler((connection, context) -> {
               failed.countDown();  // Not expecting any failure in this test case
           });

           Connection connection = Client.create().connect(firstURI.getHost(), firstURI.getPort(), options);

           firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);

           connection.openFuture().get();

           firstPeer.close();

           secondPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);

           // Should connect, then fail and attempt to connect to second and be rejected then reconnect to third.
           assertTrue(connected.await(5, TimeUnit.SECONDS));
           assertTrue(disconnected.await(5, TimeUnit.SECONDS));
           assertTrue(reconnected.await(5, TimeUnit.SECONDS));
           assertEquals(1, failed.getCount());

           thirdPeer.expectClose().respond();
           connection.close();

           thirdPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testClientReconnectsWhenConnectionDropsAfterOpenReceived() throws Exception {
        doTestClientReconnectsWhenConnectionDropsAfterOpenReceived(0);
    }

    @Test
    public void testClientReconnectsWhenConnectionDropsAfterDelayAfterOpenReceived() throws Exception {
        doTestClientReconnectsWhenConnectionDropsAfterOpenReceived(20);
    }

    private void doTestClientReconnectsWhenConnectionDropsAfterOpenReceived(int dropDelay) throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen();
            if (dropDelay > 0) {
                firstPeer.dropAfterLastHandler(dropDelay);
            } else {
                firstPeer.dropAfterLastHandler();
            }
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch connected = new CountDownLatch(1);
            final AtomicReference<String> connectedHost = new AtomicReference<>();
            final AtomicReference<Integer> connectedPort = new AtomicReference<>();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.connectedHandler((connection, event) -> {
                connectedHost.set(event.host());
                connectedPort.set(event.port());
                connected.countDown();
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            firstPeer.waitForScriptToComplete();

            connection.openFuture().get();

            assertTrue(connected.await(5, TimeUnit.SECONDS));
            assertEquals(backupURI.getHost(), connectedHost.get());
            assertEquals(backupURI.getPort(), connectedPort.get());

            finalPeer.waitForScriptToComplete();

            finalPeer.expectClose().respond();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testClientReconnectsWhenOpenRejected() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().reject(AmqpError.INVALID_FIELD.toString(), "Error with client Open performative");
            firstPeer.expectClose();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch connected = new CountDownLatch(1);
            final AtomicReference<String> connectedHost = new AtomicReference<>();
            final AtomicReference<Integer> connectedPort = new AtomicReference<>();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.connectedHandler((connection, event) -> {
                connectedHost.set(event.host());
                connectedPort.set(event.port());
                connected.countDown();
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            firstPeer.waitForScriptToComplete();

            connection.openFuture().get();

            assertTrue(connected.await(5, TimeUnit.SECONDS));
            assertEquals(primaryURI.getHost(), connectedHost.get());
            assertEquals(primaryURI.getPort(), connectedPort.get());

            finalPeer.waitForScriptToComplete();

            finalPeer.expectClose().respond();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testClientReconnectsWhenConnectionRemotelyClosedWithForced() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin();
            firstPeer.remoteClose().withErrorCondition(ConnectionError.CONNECTION_FORCED.toString(), "Forced disconnect").queue();
            firstPeer.expectClose();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch connected = new CountDownLatch(1);
            final CountDownLatch disconnected = new CountDownLatch(1);
            final CountDownLatch reconnected = new CountDownLatch(1);
            final CountDownLatch failed = new CountDownLatch(1);

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.connectedHandler((connection, context) -> {
                connected.countDown();
            });
            options.interruptedHandler((connection, context) -> {
                disconnected.countDown();
            });
            options.reconnectedHandler((connection, context) -> {
                reconnected.countDown();
            });
            options.disconnectedHandler((connection, context) -> {
                failed.countDown();  // Not expecting any failure in this test case
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();

            connection.openFuture().get();

            firstPeer.waitForScriptToComplete();

            try {
                session.openFuture().get();
            } catch (Exception ex) {
                fail("Should eventually succeed in opening this Session");
            }

            // Should connect, then be remotely closed and reconnect to the alternate
            assertTrue(connected.await(5, TimeUnit.SECONDS));
            assertTrue(disconnected.await(5, TimeUnit.SECONDS));
            assertTrue(reconnected.await(5, TimeUnit.SECONDS));
            assertEquals(1, failed.getCount());

            finalPeer.waitForScriptToComplete();
            finalPeer.expectClose().respond();

            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testInitialReconnectDelayDoesNotApplyToInitialConnect() throws Exception {
        try (ProtonTestServer peer = new ProtonTestServer()) {
            peer.expectSASLAnonymousConnect();
            peer.expectOpen().respond();
            peer.expectClose().respond();
            peer.start();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);

            final URI remoteURI = peer.getServerURI();
            final int delay = 20000;
            final StopWatch watch = new StopWatch();

            Client container = Client.create();
            Connection connection = container.connect(remoteURI.getHost(), remoteURI.getPort(), options);

            connection.openFuture().get();

            long taken = watch.taken();

            final String message = "Initial connect should not have delayed for the specified initialReconnectDelay." +
                                   "Elapsed=" + taken + ", delay=" + delay;
            assertTrue(taken < delay, message);
            assertTrue(taken < 5000, "Connection took longer than reasonable: " + taken);

            connection.close();

            peer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConnectionReportsFailedAfterMaxinitialReconnectAttempts() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer()) {
            firstPeer.start();

            final URI primaryURI = firstPeer.getServerURI();

            firstPeer.close();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().maxReconnectAttempts(-1); // Try forever if connect succeeds once.
            options.reconnectOptions().maxInitialConnectionAttempts(3);
            options.reconnectOptions().warnAfterReconnectAttempts(5);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            try {
                connection.openFuture().get();
                fail("Should not successfully connect.");
            } catch (ExecutionException exe) {
                assertTrue(exe.getCause() instanceof ClientConnectionRemotelyClosedException);
            }

            try {
                connection.defaultSender();
                fail("Connection should be in a failed state now.");
            } catch (ClientConnectionRemotelyClosedException cliEx) {
            }

            connection.close();

            try {
                connection.defaultSender();
                fail("Connection should be in a closed state now.");
            } catch (ClientIllegalStateException cliEx) {
            }
        }
    }

    @Test
    public void testConnectionReportsFailedAfterMaxinitialReconnectAttemptsWithBackOff() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer()) {
            firstPeer.start();

            final URI primaryURI = firstPeer.getServerURI();

            firstPeer.close();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().maxReconnectAttempts(-1); // Try forever if connect succeeds once.
            options.reconnectOptions().maxInitialConnectionAttempts(10);
            options.reconnectOptions().warnAfterReconnectAttempts(2);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(true);
            options.reconnectOptions().maxReconnectDelay(100);

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            try {
                connection.openFuture().get();
                fail("Should not successfully connect.");
            } catch (ExecutionException exe) {
                assertTrue(exe.getCause() instanceof ClientConnectionRemotelyClosedException);
            }

            try {
                connection.defaultSender();
                fail("Connection should be in a failed state now.");
            } catch (ClientConnectionRemotelyClosedException cliEx) {
            }

            connection.close();

            try {
                connection.defaultSender();
                fail("Connection should be in a closed state now.");
            } catch (ClientIllegalStateException cliEx) {
            }
        }
    }

    @Test
    public void testConnectionPropertiesAwaitRecoveredConnectionOpen() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.dropAfterLastHandler(100);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            // Delay the Open response so there is a definite window where the connection
            // is recovered at the transport level but not yet reopened at the AMQP level.
            finalPeer.expectOpen().respond().withProperty("test-key", "test-value").afterDelay(2000);
            finalPeer.expectClose().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch interrupted = new CountDownLatch(1);

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.interruptedHandler((connection, context) -> {
                interrupted.countDown();
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            connection.openFuture().get();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));

            // The connection is known to be reconnecting here, the remote connection state
            // must not be reported as empty while the Open exchange is still pending.
            Map<String, Object> properties = null;
            try {
                properties = connection.properties();
            } catch (Exception error) {
                // An error reported while reconnecting is acceptable, an empty result is not.
            }

            assertNotNull(properties,
                "Remote properties should not be reported as missing while the " +
                "connection is in the middle of reconnecting and not yet open to the remote");
            assertEquals("test-value", properties.get("test-key"),
                "Remote properties should come from the fully open connection");

            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConnectionClosedWhileReconnectPendingDoesNotAttemptNewConnections() throws Exception {
        final CountDownLatch interrupted = new CountDownLatch(1);

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.dropAfterLastHandler(100);
            firstPeer.start();

            // No script for the final peer, any new connection made to it after the user
            // closed the Connection should be treated as unexpected by the test.
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().reconnectDelay(500);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.interruptedHandler((connection, context) -> {
                interrupted.countDown();
            });

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            connection.openFuture().get();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));

            // Close while a delayed recovery attempt to the backup peer is still pending.
            connection.closeAsync().get(5, TimeUnit.SECONDS);

            // Wait past the reconnect delay to allow any lingering pending attempt to run.
            Thread.sleep(1000);

            assertEquals(0, finalPeer.getSaslPerformativeCount(),
                "No new connection attempts should be made to the remote after the Connection was closed");

            finalPeer.waitForScriptToComplete(1000);
        }
    }

    @Test
    public void testOldConnectionSocketClosedWhenClientReconnectsAfterLocalFailure() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            // The first peer opens the connection and then violates the protocol which
            // fails the engine locally on the client while the socket itself remains
            // fully active, the peer swallows the error Close and keeps the socket open
            // as a stalled or black holing remote would. The old connection socket should
            // be closed when the client moves on and reconnects to the backup peer.
            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.remoteOpen().queue();
            firstPeer.expectClose();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            final CountDownLatch reconnected = new CountDownLatch(1);

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());
            options.reconnectedHandler((connection, event) -> reconnected.countDown());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            connection.openFuture().get();

            assertTrue(reconnected.await(10, TimeUnit.SECONDS), "Client did not reconnect to the backup peer");

            // The failed connection cannot ever be used again so its socket must be closed
            // rather than left open against the original remote forever just in case the remote
            // does not do its own cleanup
            Wait.assertTrue("Old connection socket was not closed when the client reconnected",
                            () -> !firstPeer.hasClientConnection(), 5000);

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConnectionDefaultSessionRecreatedWhenRecoveredSessionOpenTimesOut() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectBegin().respond();
            firstPeer.start();

            // The final peer never responds to either of the recovered session Begins so both
            // are failed by their open timeouts, it then serves the new default session and
            // receiver link that the next connection level request should have created.
            final CountDownLatch sessionsRecovering = new CountDownLatch(1);

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.execute(() -> sessionsRecovering.countDown()).queue();
            finalPeer.expectBegin();
            finalPeer.expectBegin();
            finalPeer.expectEnd().optional();
            finalPeer.expectEnd().optional();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            // Short open timeout so the connection default session and its links fail the
            // stalled recovery quickly, the extra session used to detect that the timeouts
            // have been processed is given a longer timeout than the default session.
            options.openTimeout(500, TimeUnit.MILLISECONDS);

            SessionOptions stalledOptions = new SessionOptions();
            stalledOptions.openTimeout(1500, TimeUnit.MILLISECONDS);

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            // Force the lazily created connection default session to exist on this connection.
            connection.defaultSession();

            Session stalledSession = connection.openSession(stalledOptions);

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            assertTrue(sessionsRecovering.await(10, TimeUnit.SECONDS), "Client did not resume recovery to the backup peer");

            // Once the session with the longer timeout is failed the default session open
            // timeout has already expired and that session is gone for good.
            Wait.assertTrue("Recovered session open was not failed by the configured open timeout",
                            () -> isOpenFailure(stalledSession.openFuture()), 10000);

            // The cached default session was destroyed by the failed recovery so the next
            // connection level request must create a new one rather than fail forever.
            try {
                Receiver receiver = connection.openReceiver("test-queue");
                receiver.openFuture().get(5, TimeUnit.SECONDS);
            } catch (ClientException error) {
                fail("Connection should have created a new default session when the recovered " +
                     "session failed to open but got: " + error);
            }

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConnectionDefaultSenderRecreatedWhenRecoveredSenderOpenTimesOut() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond().withOfferedCapabilities("ANONYMOUS-RELAY");
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().respond();
            firstPeer.expectAttach().ofSender().respond();
            firstPeer.start();

            // The final peer never responds to either of the recovered sender Attaches so both
            // are failed by their open timeouts, it then serves the new anonymous sender that
            // the next connection level request should have created.
            final CountDownLatch sendersRecovering = new CountDownLatch(1);

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond().withOfferedCapabilities("ANONYMOUS-RELAY");
            finalPeer.execute(() -> sendersRecovering.countDown()).queue();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender();
            finalPeer.expectAttach().ofSender();
            finalPeer.expectDetach().withClosed(true).optional();
            finalPeer.expectDetach().withClosed(true).optional();
            finalPeer.expectAttach().ofSender().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            // Short open timeout so the lazily created anonymous sender fails the stalled
            // recovery quickly, the extra sender used to detect that the timeouts have been
            // processed is given a longer timeout than the anonymous sender inherits.
            options.openTimeout(500, TimeUnit.MILLISECONDS);

            SenderOptions stalledOptions = new SenderOptions();
            stalledOptions.openTimeout(1500, TimeUnit.MILLISECONDS);

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            // Force the lazily created anonymous sender to exist on this connection.
            connection.defaultSender().openFuture().get(5, TimeUnit.SECONDS);

            Sender stalledSender = connection.defaultSession().openSender("stalled-sender", stalledOptions);

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            assertTrue(sendersRecovering.await(10, TimeUnit.SECONDS), "Client did not resume recovery to the backup peer");

            // Once the sender with the longer timeout is failed the anonymous sender open timeout
            // has already expired and that sender is gone for good.
            Wait.assertTrue("Recovered sender open was not failed by the configured open timeout",
                            () -> isOpenFailure(stalledSender.openFuture()), 10000);

            // The cached anonymous sender was destroyed by the failed recovery so the next
            // connection level request must create a new one rather than fail forever.
            try {
                connection.defaultSender().openFuture().get(5, TimeUnit.SECONDS);
            } catch (Exception error) {
                fail("Connection should have created a new anonymous sender when the recovered " +
                     "sender failed to open but got: " + error);
            }

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testConnectionDefaultSenderRecreatedWhenDefaultSenderNeverOpenedBeforeConnectionDropped() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            // The first peer never responds to the connection Open so the lazily created default
            // sender is never opened and remains pending on the session instance that is discarded
            // when the connection is dropped before it can ever be recovered.
            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen();
            firstPeer.expectBegin().optional();
            firstPeer.start();

            // The final peer fully recovers the connection and its default session, it then serves
            // the attach of the new anonymous sender that the next connection level request should
            // have created when the previously created default sender was orphaned by the drop.
            final CountDownLatch connectionRecovered = new CountDownLatch(1);

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond().withOfferedCapabilities("ANONYMOUS-RELAY");
            finalPeer.execute(() -> connectionRecovered.countDown()).queue();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender().respond();
            finalPeer.remoteFlow().withLinkCredit(1).queue();
            finalPeer.expectTransfer().withMessage().withValue("Hello World");
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);

            // The connection open is never answered so this default sender is created in the
            // deferred state and can never be opened by the session it was attached to.
            Sender defaultSender = connection.defaultSender();
            assertFalse(defaultSender.openFuture().isDone(),
                        "Default sender should not be open while the connection open is pending");

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            assertTrue(connectionRecovered.await(10, TimeUnit.SECONDS), "Client did not recover the connection to the backup peer");
            connection.openFuture().get(5, TimeUnit.SECONDS);

            try {
                assertSame(defaultSender, connection.defaultSender());
                // After reconnect the default sender should be recreated and should be usable
                connection.defaultSender().openFuture().get(5, TimeUnit.SECONDS);
                connection.defaultSender().send(Message.create("Hello World"));
            } catch (Exception error) {
                fail("Failed getting connection default sender after reconnect: " + error);
            }

            finalPeer.waitForScriptToComplete(3, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync().get(5, TimeUnit.SECONDS);

            finalPeer.waitForScriptToComplete(3, TimeUnit.SECONDS);
        }
    }

    private static boolean isOpenFailure(Future<?> future) {
        if (!future.isDone()) {
            return false;
        }

        try {
            future.get();
            return false;
        } catch (ExecutionException expected) {
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
