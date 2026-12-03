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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import org.apache.qpid.protonj2.client.Delivery;
import org.apache.qpid.protonj2.client.NextReceiverPolicy;
import org.apache.qpid.protonj2.client.Receiver;
import org.apache.qpid.protonj2.client.ReceiverOptions;
import org.apache.qpid.protonj2.client.Session;
import org.apache.qpid.protonj2.client.SessionOptions;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.exceptions.ClientOperationTimedOutException;
import org.apache.qpid.protonj2.client.test.ImperativeClientTestCase;
import org.apache.qpid.protonj2.test.driver.ProtonTestServer;
import org.apache.qpid.protonj2.types.messaging.AmqpValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests that validate client Session behavior after a client reconnection.
 */
@Timeout(20)
class ReconnectSessionTest extends ImperativeClientTestCase {

    private static final Logger LOG = LoggerFactory.getLogger(ReconnectSessionTest.class);

    @Test
    public void testOpenedSessionRecoveredAfterConnectionDropped() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.idleTimeout(5, TimeUnit.SECONDS);
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession().openFuture().get();

            firstPeer.waitForScriptToComplete();

            connection.openFuture().get();

            finalPeer.waitForScriptToComplete();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            session.close();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testSessionCreationRecoversAfterDropWithNoBeginResponse() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin();
            firstPeer.dropAfterLastHandler(20);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.expectClose().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();

            firstPeer.waitForScriptToComplete();

            Receiver receiver = session.openFuture().get().openReceiver("queue").openFuture().get();

            assertNull(receiver.tryReceive());

            connection.close();

            finalPeer.waitForScriptToComplete(1000);
        }
    }

    @Test
    public void testMultipleSessionCreationRecoversAfterDropWithNoBeginResponse() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer intermediatePeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectBegin();
            firstPeer.dropAfterLastHandler(20);
            firstPeer.start();

            intermediatePeer.expectSASLAnonymousConnect();
            intermediatePeer.expectOpen().respond();
            intermediatePeer.expectBegin().respond();
            intermediatePeer.expectBegin();
            intermediatePeer.dropAfterLastHandler();
            intermediatePeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectBegin().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI intermediateURI = intermediatePeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.idleTimeout(5, TimeUnit.SECONDS);
            options.reconnectOptions().addReconnectLocation(intermediateURI.getHost(), intermediateURI.getPort());
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session1 = connection.openSession();
            Session session2 = connection.openSession();

            firstPeer.waitForScriptToComplete();
            intermediatePeer.waitForScriptToComplete();

            // Await both being open before doing work to make the outcome predictable
            session1.openFuture().get();
            session2.openFuture().get();

            finalPeer.waitForScriptToComplete();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.expectClose().respond();

            Receiver receiver1 = session1.openReceiver("queue").openFuture().get();
            Receiver receiver2 = session2.openReceiver("queue").openFuture().get();

            assertNull(receiver1.tryReceive());
            assertNull(receiver2.tryReceive());

            connection.close();

            finalPeer.waitForScriptToComplete(1000);
        }
    }

    @Test
    public void testSessionOpenTimeoutWhenNoRemoteBeginArrivesTimeoutWithReconnection() throws Exception {
        doTestSessionOpenTimeoutWhenNoRemoteBeginArrives(true);
    }

    @Test
    public void testSessionOpenTimeoutWhenNoRemoteBeginArrivesNoTimeoutWithReconnection() throws Exception {
        doTestSessionOpenTimeoutWhenNoRemoteBeginArrives(false);
    }

    /*
     * Tests that session open timeout is preserved across reconnection boundaries
     */
    private void doTestSessionOpenTimeoutWhenNoRemoteBeginArrives(boolean timeout) throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin();
            firstPeer.dropAfterLastHandler();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().optional();  // Might not arrive if timed out already
            finalPeer.expectEnd().optional();
            finalPeer.expectClose().respond();
            finalPeer.start();

            final URI firstURI = firstPeer.getServerURI();
            final URI finalURI = finalPeer.getServerURI();

            LOG.info("Test started, peer listening on: {}", firstURI);

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(finalURI.getHost(), finalURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(firstURI.getHost(), firstURI.getPort(), options);
            Session session = connection.openSession(new SessionOptions().openTimeout(500));

            try {
                if (timeout) {
                    session.openFuture().get(500, TimeUnit.MILLISECONDS);
                } else {
                    session.openFuture().get();
                }

                fail("Session Open should timeout when no Begin response and complete future with error.");
            } catch (Throwable error) {
                LOG.info("Session open failed with error: ", error);
            }

            connection.closeAsync().get();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testNextReceiverCompletesAfterDeliveryArrivesRandom() throws Exception {
        doTestNextReceiverCompletesAfterDeliveryArrives(NextReceiverPolicy.RANDOM);
    }

    @Test
    public void testNextReceiverCompletesAfterDeliveryArrivesLargestBacklog() throws Exception {
        doTestNextReceiverCompletesAfterDeliveryArrives(NextReceiverPolicy.LARGEST_BACKLOG);
    }

    @Test
    public void testNextReceiverCompletesAfterDeliveryArrivesSmallestBacklog() throws Exception {
        doTestNextReceiverCompletesAfterDeliveryArrives(NextReceiverPolicy.SMALLEST_BACKLOG);
    }

    @Test
    public void testNextReceiverCompletesAfterDeliveryArrivesFirstAvailable() throws Exception {
        doTestNextReceiverCompletesAfterDeliveryArrives(NextReceiverPolicy.FIRST_AVAILABLE);
    }

    public void doTestNextReceiverCompletesAfterDeliveryArrives(NextReceiverPolicy policy) throws Exception {
        byte[] payload = createEncodedMessage(new AmqpValue<String>("Hello World"));

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().respond();
            firstPeer.expectFlow().withLinkCredit(10);
            firstPeer.dropAfterLastHandler();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow().withLinkCredit(10);
            finalPeer.start();

            final URI firstURI = firstPeer.getServerURI();
            final URI finalURI = finalPeer.getServerURI();

            LOG.info("Test started, peer listening on: {}", firstURI);

            final CountDownLatch done = new CountDownLatch(1);

            ConnectionOptions options = new ConnectionOptions();
            options.defaultNextReceiverPolicy(policy);
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(finalURI.getHost(), finalURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(firstURI.getHost(), firstURI.getPort(), options);

            ForkJoinPool.commonPool().execute(() -> {
                try {
                    Receiver receiver = connection.nextReceiver();
                    Delivery delivery = receiver.receive();
                    LOG.info("Next receiver returned delivery with body: {}", delivery.message().body());
                    done.countDown();
                } catch (ClientException e) {
                    e.printStackTrace();
                }
            });

            ReceiverOptions receiverOptions = new ReceiverOptions().creditWindow(10).autoAccept(false);
            connection.openReceiver("test-receiver1", receiverOptions).openFuture().get();

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();

            finalPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withMore(false)
                                      .withMessageFormat(0)
                                      .withPayload(payload).later(15);

            finalPeer.waitForScriptToComplete();

            assertTrue(done.await(10, TimeUnit.SECONDS));

            finalPeer.waitForScriptToComplete();
            finalPeer.expectClose().respond();

            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testSessionCloseStartedBeforeDisconnectIsNotRecoveredOnReconnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectEnd();  // No response, the remote End is lost with the dropped connection.
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond(); // New session on reconnection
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

            // Initiate the close so that the End has been sent but not answered when the drop occurs.
            session.closeAsync();

            firstPeer.waitForScriptToComplete();

            // The close was initiated locally before the connection failed, it should be seen
            // as finished by the client as soon as the connection detected the failure.
            try {
                session.closeAsync().get(5, TimeUnit.SECONDS);
            } catch (TimeoutException te) {
                fail("Session close should complete during reconnection and not hang waiting for " +
                     "a remote End that was lost when the connection dropped: " + te.getMessage());
            }

            // Create a new session after connection recovers
            connection.openSession().openFuture().get();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testSessionCloseTimedOutBeforeDisconnectIsNotRecoveredOnReconnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            // The End for the close is received but never answered, leaving the close
            // pending on the client side until the close timeout fires.
            firstPeer.expectEnd();
            firstPeer.start();

            // The session close was completed locally by the timeout so the session must
            // not be recreated on recovery, only the connection level exchange is scripted
            // here and any Begin from the client would fail the script.
            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession(new SessionOptions().closeTimeout(250)).openFuture().get();

            try {
                session.closeAsync().get();
                fail("Session close should have timed out waiting for the remote End response");
            } catch (ExecutionException ex) {
                assertTrue(ex.getCause() instanceof ClientOperationTimedOutException,
                    "Expected timeout failure but got: " + ex.getCause());
            }

            firstPeer.waitForScriptToComplete();
            firstPeer.dropConnection();

            finalPeer.waitForScriptToComplete();

            finalPeer.expectClose().respond();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRecoveredSessionPropertiesAwaitRecoveredSessionOpen() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            // The original Begin response carries a session property so the value can be
            // verified before the connection drops and compared against the value that
            // is offered again by the recovered session open afterwards.
            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond().withProperty("generation", "original");
            firstPeer.start();

            // The final peer delays the recovered Begin response so there is a definite
            // window where the session is being recovered at the transport level but is
            // not yet reopened at the AMQP level, and offers a new property value from
            // the recovered Begin to prove the result comes from the new connection state.
            final CountDownLatch sessionRecovering = new CountDownLatch(1);

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.execute(() -> sessionRecovering.countDown()).queue();
            finalPeer.expectBegin().respond().withProperty("generation", "recovered").afterDelay(1000);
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

            Map<String, Object> properties = session.properties();
            assertEquals("original", properties.get("generation"),
                    "Remote session properties should come from the original connection Begin");

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            assertTrue(sessionRecovering.await(10, TimeUnit.SECONDS), "Client did not resume recovery to the backup peer");

            // The session is known to be reconnecting here, the remote session state
            // must not be reported as empty while the Begin exchange is still pending.
            properties = session.properties();

            assertNotNull(properties,
                "Remote session properties should not be reported as missing while the " +
                "session is in the middle of being recovered and not yet open to the remote");
            assertEquals("recovered", properties.get("generation"),
                "Remote session properties should come from the fully recovered session open");

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRecoveredSessionOpenTimesOutWhenRemoteDoesNotRespondToBegin() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.start();

            // The final peer recovers the connection but never responds to the recovered
            // Begin, the configured session open timeout should eventually fail the stalled
            // recovery on the live connection instead of hanging forever.
            final CountDownLatch sessionRecovering = new CountDownLatch(1);

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.execute(() -> sessionRecovering.countDown()).queue();
            finalPeer.expectBegin();
            finalPeer.expectEnd().optional();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().reconnectDelay(10);
            options.reconnectOptions().useReconnectBackOff(false);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            SessionOptions sessionOptions = new SessionOptions();
            sessionOptions.openTimeout(500, TimeUnit.MILLISECONDS);

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession(sessionOptions);
            session.openFuture().get(5, TimeUnit.SECONDS);

            // The session is fully open on the original connection, drop that now so the
            // recovery performed on the final peer is of an already opened session.
            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            final AtomicReference<ClientException> error = new AtomicReference<>();
            final CountDownLatch latch = new CountDownLatch(1);

            assertTrue(sessionRecovering.await(10, TimeUnit.SECONDS), "Client did not resume recovery to the backup peer");

            ForkJoinPool.commonPool().execute(() -> {
                try {
                    session.properties();
                } catch (ClientException e) {
                    error.set(e);
                } finally {
                    latch.countDown();
                }
            });

            // The open timeout should trip because the recovered Begin is never answered
            // which fails the pending request for the remote session state.
            assertTrue(latch.await(5, TimeUnit.SECONDS),
                    "Session open timeout did not fail the pending request for remote session state");
            assertNotNull(error.get(), "Session open timeout should have failed the pending request");
            assertTrue(error.get() instanceof ClientOperationTimedOutException,
                    "Session should be failed with an open timeout error but was: " + error.get());

            // The stalled session is shut down by the timeout so it can no longer be used.
            try {
                session.openSender("test");
                fail("Session should have been closed when its recovery open timed out");
            } catch (ClientOperationTimedOutException expected) {
            }

            finalPeer.waitForScriptToComplete(3, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync();

            finalPeer.waitForScriptToComplete(3, TimeUnit.SECONDS);
        }
    }
}
