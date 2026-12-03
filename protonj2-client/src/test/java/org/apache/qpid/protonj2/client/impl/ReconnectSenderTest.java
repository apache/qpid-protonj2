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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.qpid.protonj2.client.Client;
import org.apache.qpid.protonj2.client.Connection;
import org.apache.qpid.protonj2.client.ConnectionOptions;
import org.apache.qpid.protonj2.client.DeliveryState;
import org.apache.qpid.protonj2.client.Message;
import org.apache.qpid.protonj2.client.Sender;
import org.apache.qpid.protonj2.client.SenderOptions;
import org.apache.qpid.protonj2.client.Session;
import org.apache.qpid.protonj2.client.Tracker;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.exceptions.ClientLinkRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientOperationTimedOutException;
import org.apache.qpid.protonj2.client.exceptions.ClientUnsupportedOperationException;
import org.apache.qpid.protonj2.client.test.ImperativeClientTestCase;
import org.apache.qpid.protonj2.test.driver.ProtonTestServer;
import org.apache.qpid.protonj2.types.transport.AmqpError;
import org.apache.qpid.protonj2.types.transport.ConnectionError;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests that validate Sender behavior after a client reconnection.
 */
@Timeout(20)
class ReconnectSenderTest extends ImperativeClientTestCase {

    private static final Logger LOG = LoggerFactory.getLogger(SenderTest.class);

    @Test
    public void testOpenedSenderRecoveredAfterConnectionDropped() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            Sender sender = session.openSender("test");

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();
            finalPeer.expectDetach().withClosed(true).respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            sender.close();
            session.close();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testInFlightSendFailedAfterConnectionDroppedAndNotResent() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.expectBegin().respond();
           firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           firstPeer.remoteFlow().withLinkCredit(1).queue();
           firstPeer.expectTransfer().withNonNullPayload();
           firstPeer.dropAfterLastHandler(15);
           firstPeer.start();

           finalPeer.expectSASLAnonymousConnect();
           finalPeer.expectOpen().respond();
           finalPeer.expectBegin().respond();
           finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           finalPeer.start();

           final URI primaryURI = firstPeer.getServerURI();
           final URI backupURI = finalPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

           Client container = Client.create();
           Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
           Session session = connection.openSession();
           Sender sender = session.openSender("test");

           final AtomicReference<Tracker> tracker = new AtomicReference<>();
           final AtomicReference<ClientException> error = new AtomicReference<>();
           final CountDownLatch latch = new CountDownLatch(1);

           ForkJoinPool.commonPool().execute(() -> {
               try {
                   tracker.set(sender.send(Message.create("Hello")));
               } catch (ClientException e) {
                   error.set(e);
               } finally {
                   latch.countDown();
               }
           });

           firstPeer.waitForScriptToComplete();
           finalPeer.waitForScriptToComplete();
           finalPeer.expectDetach().withClosed(true).respond();
           finalPeer.expectEnd().respond();
           finalPeer.expectClose().respond();

           assertTrue(latch.await(10, TimeUnit.SECONDS), "Should have failed previously sent message");
           assertNotNull(tracker.get());
           assertNull(error.get());
           assertThrows(ClientConnectionRemotelyClosedException.class, () -> tracker.get().awaitSettlement());

           sender.close();
           session.close();
           connection.close();

           finalPeer.waitForScriptToComplete();
       }
    }

    @Test
    public void testInFlightSendFailedAfterConnectionForcedCloseAndNotResent() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.expectBegin().respond();
           firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           firstPeer.remoteFlow().withLinkCredit(1).queue();
           firstPeer.expectTransfer().withNonNullPayload();
           firstPeer.remoteClose()
                    .withErrorCondition(ConnectionError.CONNECTION_FORCED.toString(), "Forced disconnect").queue().afterDelay(20);
           firstPeer.expectClose();
           firstPeer.start();

           finalPeer.expectSASLAnonymousConnect();
           finalPeer.expectOpen().respond();
           finalPeer.expectBegin().respond();
           finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           finalPeer.start();

           final URI primaryURI = firstPeer.getServerURI();
           final URI backupURI = finalPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

           Client container = Client.create();
           Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
           Session session = connection.openSession();
           Sender sender = session.openSender("test");

           final AtomicReference<Tracker> tracker = new AtomicReference<>();
           final AtomicReference<ClientException> error = new AtomicReference<>();
           final CountDownLatch latch = new CountDownLatch(1);

           ForkJoinPool.commonPool().execute(() -> {
               try {
                   tracker.set(sender.send(Message.create("Hello")));
               } catch (ClientException e) {
                   error.set(e);
               } finally {
                   latch.countDown();
               }
           });

           firstPeer.waitForScriptToComplete();
           finalPeer.waitForScriptToComplete();
           finalPeer.expectDetach().withClosed(true).respond();
           finalPeer.expectEnd().respond();
           finalPeer.expectClose().respond();

           assertTrue(latch.await(10, TimeUnit.SECONDS), "Should have failed previously sent message");
           assertNotNull(tracker.get());
           assertNull(error.get());
           assertThrows(ClientConnectionRemotelyClosedException.class, () -> tracker.get().awaitSettlement());

           sender.close();
           session.close();
           connection.close();

           finalPeer.waitForScriptToComplete();
       }
    }

    @Test
    public void testInFlightSendFailedAfterConnectionForcedCloseAndNotResentNextSendSucceeds() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.expectBegin().respond();
           firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           firstPeer.remoteFlow().withLinkCredit(1).queue();
           firstPeer.expectTransfer().withNonNullPayload();
           firstPeer.remoteClose()
                    .withErrorCondition(ConnectionError.CONNECTION_FORCED.toString(), "Forced disconnect").queue().afterDelay(20);
           firstPeer.expectClose();
           firstPeer.start();

           finalPeer.expectSASLAnonymousConnect();
           finalPeer.expectOpen().respond();
           finalPeer.expectBegin().respond();
           finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           finalPeer.remoteFlow().withLinkCredit(1).queue();
           finalPeer.start();

           final URI primaryURI = firstPeer.getServerURI();
           final URI backupURI = finalPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

           Client container = Client.create();
           Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
           Session session = connection.openSession();
           Sender sender = session.openSender("test");

           final AtomicReference<Tracker> tracker = new AtomicReference<>();
           final AtomicReference<ClientException> error = new AtomicReference<>();
           final CountDownLatch latch = new CountDownLatch(1);

           ForkJoinPool.commonPool().execute(() -> {
               try {
                   tracker.set(sender.send(Message.create("Hello")));
               } catch (ClientException e) {
                   error.set(e);
               } finally {
                   latch.countDown();
               }
           });

           firstPeer.waitForScriptToComplete();
           finalPeer.waitForScriptToComplete();
           finalPeer.expectTransfer().withNonNullPayload().accept();
           finalPeer.expectDetach().withClosed(true).respond();
           finalPeer.expectEnd().respond();
           finalPeer.expectClose().respond();

           assertTrue(latch.await(10, TimeUnit.SECONDS), "Should have failed previously sent message");
           assertNotNull(tracker.get());
           assertNull(error.get());
           assertThrows(ClientConnectionRemotelyClosedException.class, () -> tracker.get().awaitSettlement());

           Tracker tracked = sender.send(Message.create("Hello"));
           assertTrue(tracked.awaitAccepted().remoteSettled());

           sender.close();
           session.close();
           connection.close();

           finalPeer.waitForScriptToComplete();
       }
    }

    @Test
    public void testSendBlockedOnCreditGetsSentAfterReconnectFromForcedCloseAndCreditGranted() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.expectBegin().respond();
           firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           firstPeer.remoteClose()
                    .withErrorCondition(ConnectionError.CONNECTION_FORCED.toString(), "Forced disconnect").queue().afterDelay(20);
           firstPeer.expectClose();
           firstPeer.start();

           finalPeer.expectSASLAnonymousConnect();
           finalPeer.expectOpen().respond();
           finalPeer.expectBegin().respond();
           finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           finalPeer.start();

           final URI primaryURI = firstPeer.getServerURI();
           final URI backupURI = finalPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

           Client container = Client.create();
           Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
           Session session = connection.openSession();
           Sender sender = session.openSender("test");

           final AtomicReference<Tracker> tracker = new AtomicReference<>();
           final AtomicReference<Exception> sendError = new AtomicReference<>();
           final CountDownLatch latch = new CountDownLatch(1);

           ForkJoinPool.commonPool().execute(() -> {
               try {
                   tracker.set(sender.send(Message.create("Hello")));
               } catch (ClientException e) {
                   sendError.set(e);
               } finally {
                   latch.countDown();
               }
           });

           firstPeer.waitForScriptToComplete();
           finalPeer.waitForScriptToComplete();
           finalPeer.expectTransfer().withNonNullPayload()
                                     .respond()
                                     .withSettled(true).withState().accepted();
           finalPeer.expectDetach().withClosed(true).respond();
           finalPeer.expectEnd().respond();
           finalPeer.expectClose().respond();

           // Grant credit now and await expected message send.
           finalPeer.remoteFlow().withDeliveryCount(0)
                                 .withLinkCredit(10)
                                 .withIncomingWindow(10)
                                 .withOutgoingWindow(10)
                                 .withNextIncomingId(0)
                                 .withNextOutgoingId(1).now();

           assertTrue(latch.await(10, TimeUnit.SECONDS), "Should have sent blocked message");
           assertNull(sendError.get());
           assertNotNull(tracker.get());

           Tracker send = tracker.get();
           assertSame(tracker.get(), send.awaitSettlement(10, TimeUnit.SECONDS));
           assertTrue(send.remoteSettled());
           assertEquals(DeliveryState.accepted(), send.remoteState());

           sender.close();
           session.close();
           connection.close();

           finalPeer.waitForScriptToComplete();
       }
    }

    @Test
    public void testSendBlockedOnCreditGetsSentAfterReconnectAndCreditGranted() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.expectBegin().respond();
           firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           firstPeer.dropAfterLastHandler(15);
           firstPeer.start();

           finalPeer.expectSASLAnonymousConnect();
           finalPeer.expectOpen().respond();
           finalPeer.expectBegin().respond();
           finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           finalPeer.start();

           final URI primaryURI = firstPeer.getServerURI();
           final URI backupURI = finalPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

           Client container = Client.create();
           Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
           Session session = connection.openSession();
           Sender sender = session.openSender("test");

           final AtomicReference<Tracker> tracker = new AtomicReference<>();
           final AtomicReference<Exception> sendError = new AtomicReference<>();
           final CountDownLatch latch = new CountDownLatch(1);

           ForkJoinPool.commonPool().execute(() -> {
               try {
                   tracker.set(sender.send(Message.create("Hello")));
               } catch (ClientException e) {
                   sendError.set(e);
               } finally {
                   latch.countDown();
               }
           });

           firstPeer.waitForScriptToComplete();
           finalPeer.waitForScriptToComplete();
           finalPeer.expectTransfer().withNonNullPayload()
                                     .respond()
                                     .withSettled(true).withState().accepted();
           finalPeer.expectDetach().withClosed(true).respond();
           finalPeer.expectEnd().respond();
           finalPeer.expectClose().respond();

           // Grant credit now and await expected message send.
           finalPeer.remoteFlow().withDeliveryCount(0)
                                 .withLinkCredit(10)
                                 .withIncomingWindow(10)
                                 .withOutgoingWindow(10)
                                 .withNextIncomingId(0)
                                 .withNextOutgoingId(1).now();

           assertTrue(latch.await(10, TimeUnit.SECONDS), "Should have sent blocked message");
           assertNull(sendError.get());
           assertNotNull(tracker.get());

           Tracker send = tracker.get();
           assertSame(tracker.get(), send.awaitSettlement(10, TimeUnit.SECONDS));
           assertTrue(send.remoteSettled());
           assertEquals(DeliveryState.accepted(), send.remoteState());

           sender.close();
           session.close();
           connection.close();

           finalPeer.waitForScriptToComplete();
       }
    }

    @Test
    public void testAwaitSettlementOnSendFiredBeforeConnectionDrops() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

           firstPeer.expectSASLAnonymousConnect();
           firstPeer.expectOpen().respond();
           firstPeer.expectBegin().respond();
           firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           firstPeer.remoteFlow().withLinkCredit(1).queue();
           firstPeer.expectTransfer().withNonNullPayload();
           firstPeer.dropAfterLastHandler(15);
           firstPeer.start();

           finalPeer.expectSASLAnonymousConnect();
           finalPeer.expectOpen().respond();
           finalPeer.expectBegin().respond();
           finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
           finalPeer.start();

           final URI primaryURI = firstPeer.getServerURI();
           final URI backupURI = finalPeer.getServerURI();

           ConnectionOptions options = new ConnectionOptions();
           options.reconnectOptions().reconnectEnabled(true);
           options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

           Client container = Client.create();
           Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
           Session session = connection.openSession();
           Sender sender = session.openSender("test");
           Tracker tracker = sender.send(Message.create("Hello"));

           firstPeer.waitForScriptToComplete();
           finalPeer.waitForScriptToComplete();
           finalPeer.expectDetach().withClosed(true).respond();
           finalPeer.expectEnd().respond();
           finalPeer.expectClose().respond();

           try {
               tracker.awaitSettlement(120, TimeUnit.SECONDS);
               fail("Should not be able to successfully await settlement");
           } catch (ClientConnectionRemotelyClosedException crce) {}

           assertFalse(tracker.remoteSettled());
           assertNull(tracker.remoteState());

           sender.close();
           session.close();
           connection.close();

           finalPeer.waitForScriptToComplete();
       }
    }

    @Test
    public void testMultipleSenderCreationRecoversAfterDropWithNoAttachResponse() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer intermediatePeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().respond();
            firstPeer.expectAttach().ofSender();
            firstPeer.dropAfterLastHandler(20);
            firstPeer.start();

            intermediatePeer.expectSASLAnonymousConnect();
            intermediatePeer.expectOpen().respond();
            intermediatePeer.expectBegin().respond();
            intermediatePeer.expectAttach().ofSender();
            intermediatePeer.expectAttach().ofSender();
            intermediatePeer.dropAfterLastHandler();
            intermediatePeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender().respond();
            finalPeer.expectAttach().ofSender().respond();
            finalPeer.expectClose().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI intermediateURI = intermediatePeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(intermediateURI.getHost(), intermediateURI.getPort());
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();

            Sender sender1 = session.openSender("queue-1");
            Sender sender2 = session.openSender("queue-2");

            firstPeer.waitForScriptToComplete();
            intermediatePeer.waitForScriptToComplete();

            // Await both being open before doing work to make the outcome predictable
            sender1.openFuture().get();
            sender2.openFuture().get();

            assertNull(sender1.trySend(Message.create("test")));
            assertNull(sender2.trySend(Message.create("test")));

            connection.close();

            finalPeer.waitForScriptToComplete(1000);
        }
    }

    @Test
    public void testSenderCloseStartedBeforeDisconnectIsNotRecoveredOnReconnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
            firstPeer.expectDetach();  // No response, the remote Detach is lost with the dropped connection.
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender().withTarget().withAddress("test-2").and().respond();
            finalPeer.expectClose().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession().openFuture().get();
            Sender sender = session.openSender("test").openFuture().get();

            // Initiate the close so that the Detach has been sent but not answered when the drop occurs.
            sender.closeAsync();

            firstPeer.waitForScriptToComplete();

            // The close was initiated locally before the connection failed, it should be seen
            // as finished by the client as soon as the connection is detected as failed.
            try {
                sender.closeAsync().get(5, TimeUnit.SECONDS);
            } catch (TimeoutException te) {
                fail("Sender close should complete during reconnection and not hang waiting for " +
                     "a remote Detach that was lost when the connection dropped: " + te.getMessage());
            }

            session.openSender("test-2").openFuture().get();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testSenderCloseTimedOutBeforeDisconnectIsNotRecoveredOnReconnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();
            // The Detach for the close is received but never answered, leaving the close
            // pending on the client side until the close timeout fires.
            firstPeer.expectDetach().withClosed(true);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            Sender sender = session.openSender("test", new SenderOptions().closeTimeout(250));

            sender.openFuture().get();

            try {
                sender.closeAsync().get();
                fail("Sender close should have timed out waiting for the remote Detach response");
            } catch (ExecutionException ex) {
                assertTrue(ex.getCause() instanceof ClientOperationTimedOutException,
                    "Expected timeout failure but got: " + ex.getCause());
            }

            firstPeer.waitForScriptToComplete();
            firstPeer.dropConnection();

            // The close was completed locally by the timeout so the sender must not be
            // recreated when the connection recovers, only the session and connection close
            // processing should be seen by the new connection.
            finalPeer.waitForScriptToComplete();

            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            session.close();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testAnonymousSenderFailsAfterReconnectToPeerWithoutAnonymousRelay() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond().withOfferedCapabilities("ANONYMOUS-RELAY");
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().withTarget().withAddress(Matchers.nullValue()).and().respond();
            firstPeer.dropAfterLastHandler(10);
            firstPeer.start();

            // The recovered connection is to a peer that does not offer anonymous relay, and the remote
            // should reject the attach once the connection is rebuilt, we should handle that and close the
            // sender once detached.
            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender().withTarget().withAddress(Matchers.nullValue()).and().respond().withNullTarget();
            finalPeer.remoteDetach().withErrorCondition(AmqpError.NOT_IMPLEMENTED.toString(), "Remote does not support anonymous senders").queue();
            finalPeer.expectDetach();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Sender anonymousSender = connection.openAnonymousSender();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectAttach().ofSender().withTarget().withAddress("test").and().respond();

            try {
                connection.openAnonymousSender();
                fail("Should not be able to open an anonymous sender when remote does not offer anonymous relay");
            } catch (ClientUnsupportedOperationException unsupported) {
                LOG.info("Caught expected error: ", unsupported);
            }

            // Anonymous sender should have been closed by the remote
            assertThrows(ClientLinkRemotelyClosedException.class, () -> anonymousSender.send(Message.create("Test")));

            connection.openSender("test").openFuture().get(5, TimeUnit.SECONDS);

            finalPeer.expectClose().respond();

            connection.closeAsync().get(5, TimeUnit.SECONDS);

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRecoveredSenderOpenTimesOutWhenRemoteDoesNotRespondToAttach() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().respond();
            firstPeer.start();

            // The final peer opens the connection and session but never responds to the
            // recovered sender attach, the configured link open timeout should eventually
            // fail the stalled recovery on the live connection instead of hanging forever.
            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofSender();
            finalPeer.expectDetach().withClosed(true);
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            final CountDownLatch reconnected = new CountDownLatch(1);
            options.reconnectedHandler((conn, event) -> reconnected.countDown());

            SenderOptions senderOptions = new SenderOptions();
            senderOptions.openTimeout(500, TimeUnit.MILLISECONDS);

            final Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            session.openFuture().get(5, TimeUnit.SECONDS);
            Sender sender = session.openSender("test", senderOptions);
            sender.openFuture().get(5, TimeUnit.SECONDS);

            // The sender and session are fully open on the original connection, drop that
            // now so the link recovery on the final peer is of an already opened sender.
            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            final AtomicReference<Tracker> tracker = new AtomicReference<>();
            final AtomicReference<ClientException> error = new AtomicReference<>();
            final CountDownLatch latch = new CountDownLatch(1);

            assertTrue(reconnected.await(10, TimeUnit.SECONDS), "Client did not reconnect to the backup peer");

            ForkJoinPool.commonPool().execute(() -> {
                try {
                    tracker.set(sender.send(Message.create("Hello")));
                } catch (ClientException e) {
                    error.set(e);
                } finally {
                    latch.countDown();
                }
            });

            // The open timeout should trip and force close the link since the remote never responded
            // following the reconnect which 
            assertTrue(latch.await(5, TimeUnit.SECONDS),
                    "Send was not failed by a recovery open timeout and remains blocked on the stalled link");
            assertNull(tracker.get(), "Send should have failed when the recovered link never opened");
            assertNotNull(error.get(), "Send should have been failed with an error");

            finalPeer.waitForScriptToComplete(3, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(3, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRecoveredSenderPropertiesAwaitRecoveredLinkAttach() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            // The original attach response carries a link property so the value can be
            // verified before the connection drops and compared against the value that
            // is offered again by the recovered link attach afterwards.
            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofSender().respond().withProperty("generation", "original");
            firstPeer.start();

            // The final peer delays the recovered attach response so there is a definite
            // window where the link is being recovered at the transport level but is not
            // yet reopened at the AMQP level, and offers a new property value from the
            // recovered attach to prove the result comes from the new connection state.
            final CountDownLatch linkRecovering = new CountDownLatch(1);

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.execute(() -> linkRecovering.countDown()).queue();
            finalPeer.expectAttach().ofSender().respond().withProperty("generation", "recovered").afterDelay(2000);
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
            Session session = connection.openSession();
            session.openFuture().get(5, TimeUnit.SECONDS);
            Sender sender = session.openSender("test");
            sender.openFuture().get(5, TimeUnit.SECONDS);

            Map<String, Object> properties = sender.properties();
            assertEquals("original", properties.get("generation"),
                    "Remote link properties should come from the original connection attach");

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            assertTrue(linkRecovering.await(10, TimeUnit.SECONDS), "Client did not resume recovery to the backup peer");

            // The link is known to be reconnecting here, the remote link state must
            // not be reported as empty while the Attach exchange is still pending.
            properties = sender.properties();
            assertNotNull(properties,
                "Remote link properties should not be reported as missing while the " +
                "link is in the middle of being recovered and not yet open to the remote");
            assertEquals("recovered", properties.get("generation"),
                "Remote link properties should come from the fully recovered link attach");

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }
}
