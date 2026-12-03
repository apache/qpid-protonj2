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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.net.URI;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.qpid.protonj2.client.Client;
import org.apache.qpid.protonj2.client.Connection;
import org.apache.qpid.protonj2.client.ConnectionOptions;
import org.apache.qpid.protonj2.client.Delivery;
import org.apache.qpid.protonj2.client.Receiver;
import org.apache.qpid.protonj2.client.ReceiverOptions;
import org.apache.qpid.protonj2.client.Session;
import org.apache.qpid.protonj2.client.exceptions.ClientConnectionRemotelyClosedException;
import org.apache.qpid.protonj2.client.exceptions.ClientOperationTimedOutException;
import org.apache.qpid.protonj2.client.exceptions.ClientResourceRemotelyClosedException;
import org.apache.qpid.protonj2.client.test.ImperativeClientTestCase;
import org.apache.qpid.protonj2.test.driver.ProtonTestServer;
import org.apache.qpid.protonj2.types.messaging.AmqpValue;
import org.apache.qpid.protonj2.types.transport.ConnectionError;
import org.apache.qpid.protonj2.types.transport.Role;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests that validate Receiver behavior after a client reconnection.
 */
@Timeout(20)
class ReconnectReceiverTest extends ImperativeClientTestCase {

    private static final Logger LOG = LoggerFactory.getLogger(ReconnectReceiverTest.class);

    @Test
    public void testOpenedReceiverRecoveredAfterConnectionDroppedCreditWindow() throws Exception {
        doTestOpenedReceiverRecoveredAfterConnectionDropped(false);
    }

    @Test
    public void testOpenedReceiverRecoveredAfterConnectionDroppedFixedCreditGrant() throws Exception {
        doTestOpenedReceiverRecoveredAfterConnectionDropped(true);
    }

    private void doTestOpenedReceiverRecoveredAfterConnectionDropped(boolean fixedCredit) throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            final int FIXED_CREDIT = 25;
            final int CREDIT_WINDOW = 15;

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().withSource().withAddress("test").and().respond();
            if (fixedCredit) {
                firstPeer.expectFlow().withLinkCredit(FIXED_CREDIT);
            } else {
                firstPeer.expectFlow().withLinkCredit(CREDIT_WINDOW);
            }
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().withSource().withAddress("test").and().respond();
            if (fixedCredit) {
                finalPeer.expectFlow().withLinkCredit(FIXED_CREDIT);
            } else {
                finalPeer.expectFlow().withLinkCredit(CREDIT_WINDOW);
            }
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            ReceiverOptions receiverOptions = new ReceiverOptions();
            if (fixedCredit) {
                receiverOptions.creditWindow(0);
            } else {
                receiverOptions.creditWindow(CREDIT_WINDOW);
            }

            Receiver receiver = session.openReceiver("test", receiverOptions);
            if (fixedCredit) {
                receiver.addCredit(FIXED_CREDIT);
            }

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();
            finalPeer.expectDetach().withClosed(true).respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            receiver.close();
            session.close();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testDynamicReceiverLinkNotRecovered() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver()
                                    .withSource().withDynamic(true).withAddress((String) null)
                                    .and().respond()
                                    .withSource().withDynamic(true).withAddress("test-dynamic-node");
            firstPeer.dropAfterLastHandler(5);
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
            ReceiverOptions receiverOptions = new ReceiverOptions().creditWindow(0);
            Receiver receiver = session.openDynamicReceiver(receiverOptions);

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            try {
                receiver.drain();
                fail("Should not be able to drain as dynamic receiver not recovered");
            } catch (ClientConnectionRemotelyClosedException ex) {
                LOG.trace("Error caught: ", ex);
            }

            receiver.close();
            session.close();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testDispositionFromDeliveryReceivedBeforeDisconnectIsNoOp() throws Exception {
        final byte[] payload = createEncodedMessage(new AmqpValue<>("Hello World"));

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            firstPeer.expectFlow().withLinkCredit(10);
            firstPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withDeliveryTag(new byte[] { 1 })
                                      .withMore(false)
                                      .withSettled(true)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue();
            firstPeer.dropAfterLastHandler(100);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            finalPeer.expectFlow().withLinkCredit(9);
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            ReceiverOptions rcvOpts = new ReceiverOptions().autoAccept(false);
            Receiver receiver = session.openReceiver("test-queue", rcvOpts);
            Delivery delivery = receiver.receive(10, TimeUnit.SECONDS);

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.waitForScriptToComplete();
            finalPeer.expectDetach().respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            assertNotNull(delivery);

            delivery.accept();

            receiver.close();
            session.close();
            connection.close();

            assertNotNull(delivery);
        }
    }

    @Test
    public void testReceiverWaitsWhenConnectionForcedDisconnect() throws Exception {
        final byte[] payload = createEncodedMessage(new AmqpValue<>("Hello World"));

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            firstPeer.expectFlow().withLinkCredit(10);
            firstPeer.remoteClose()
                     .withErrorCondition(ConnectionError.CONNECTION_FORCED.toString(), "Forced disconnect").queue().afterDelay(20);
            firstPeer.expectClose();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            finalPeer.expectFlow().withLinkCredit(10);
            finalPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withDeliveryTag(new byte[] { 1 })
                                      .withMore(false)
                                      .withSettled(true)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue().afterDelay(5);
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            ReceiverOptions rcvOpts = new ReceiverOptions().autoAccept(false);
            Receiver receiver = session.openReceiver("test-queue", rcvOpts);

            Delivery delivery = null;
            try {
                delivery = receiver.receive(10, TimeUnit.SECONDS);
            } catch (Exception ex) {
                fail("Should not have failed on blocking receive call." + ex.getMessage());
            }

            assertNotNull(delivery);

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.waitForScriptToComplete();
            finalPeer.expectDetach().respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            delivery.accept();

            receiver.close();
            session.close();
            connection.close();

            assertNotNull(delivery);
        }
    }

    @Test
    public void testReceiverCloseStartedBeforeDisconnectIsNotRecoveredOnReconnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().withSource().withAddress("test").and().respond();
            firstPeer.expectDetach();  // No response, the remote Detach is lost with the dropped connection.
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().withSource().withAddress("test-2").and().respond();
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
            ReceiverOptions receiverOptions = new ReceiverOptions().creditWindow(0);
            Receiver receiver = session.openReceiver("test", receiverOptions).openFuture().get();

            // Initiate the close so that the Detach has been sent but not answered when the drop occurs.
            receiver.closeAsync();

            firstPeer.waitForScriptToComplete();

            // The close was initiated locally before the connection failed, it should be seen
            // as finished by the client as soon as the connection is detected as failed.
            try {
                receiver.closeAsync().get(5, TimeUnit.SECONDS);
            } catch (TimeoutException te) {
                fail("Receiver close should complete during reconnection and not hang waiting for " +
                     "a remote Detach that was lost when the connection dropped: " + te.getMessage());
            }

            session.openReceiver("test-2", receiverOptions).openFuture().get();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testUnsettledDeliveryReceivedBeforeDisconnectNotCountedInRecoveryCredit() throws Exception {
        final byte[] payload = createEncodedMessage(new AmqpValue<>("Hello World"));

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            firstPeer.expectFlow().withLinkCredit(10);
            firstPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withDeliveryTag(new byte[] { 1 })
                                      .withMore(false)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue();
            firstPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(1)
                                      .withDeliveryTag(new byte[] { 2 })
                                      .withMore(false)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue();
            // Accepting the second delivery issues the Disposition that triggers the drop,
            // leaving the first delivery in the clients hands unsettled at the disconnect.
            firstPeer.expectDisposition();
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            // Client pulled two messages and regardless of what they settled we only grant
            // the amount we know was still pending and allow credit top up handling to occur
            // based on the amount of messages that has actually arrived before and after reconnect.
            finalPeer.expectFlow().withLinkCredit(8);
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            Session session = connection.openSession();
            ReceiverOptions rcvOpts = new ReceiverOptions().creditWindow(10).autoAccept(false);
            Receiver receiver = session.openReceiver("test-queue", rcvOpts);

            Delivery firstDelivery = receiver.receive(10, TimeUnit.SECONDS);
            Delivery secondDelivery = receiver.receive(10, TimeUnit.SECONDS);

            assertNotNull(firstDelivery);
            assertNotNull(secondDelivery);

            secondDelivery.accept();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectDetach().respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            receiver.close();
            session.close();
            connection.close();

            finalPeer.waitForScriptToComplete();
        }
    }

    @Test
    public void testReceiverCloseTimedOutBeforeDisconnectIsNotRecoveredOnReconnect() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().withSource().withAddress("test").and().respond();
            firstPeer.expectFlow().withLinkCredit(10);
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
            Receiver receiver = session.openReceiver("test", new ReceiverOptions().creditWindow(10).closeTimeout(250));

            receiver.openFuture().get();

            try {
                receiver.closeAsync().get();
                fail("Receiver close should have timed out waiting for the remote Detach response");
            } catch (ExecutionException ex) {
                assertTrue(ex.getCause() instanceof ClientOperationTimedOutException,
                    "Expected timeout failure but got: " + ex.getCause());
            }

            firstPeer.waitForScriptToComplete();
            firstPeer.dropConnection();

            // The close was completed locally by the timeout so the receiver must not be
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
    public void testOpenReceiverNotRecoveredWhenParentSessionBeingClosedIsDisconnected() throws Exception {
        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().withSource().withAddress("test").and().respond();
            firstPeer.expectFlow().withLinkCredit(10);
            firstPeer.expectEnd();  // No response, the remote End is lost with the dropped connection.
            firstPeer.dropAfterLastHandler(10);
            firstPeer.start();

            // Only the connection level exchange should occur on recovery, the session was
            // being closed so neither the session nor the still open receiver can be recovered.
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
            Session session = connection.openSession();
            Receiver receiver = session.openReceiver("test", new ReceiverOptions().creditWindow(10));

            receiver.openFuture().get();

            session.close();

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();

            // The receiver cannot be used or recovered as its parent session will never reopen,
            // however the close of the receiver must still complete once the session shutdown
            // processing takes place after the connection failure.
            assertThrows(ClientResourceRemotelyClosedException.class, () -> receiver.receive());
            assertNotNull(receiver.closeAsync().get(5, TimeUnit.SECONDS));

            finalPeer.expectClose().respond();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }
}
