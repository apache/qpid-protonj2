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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.qpid.protonj2.client.Client;
import org.apache.qpid.protonj2.client.Connection;
import org.apache.qpid.protonj2.client.ConnectionOptions;
import org.apache.qpid.protonj2.client.StreamDelivery;
import org.apache.qpid.protonj2.client.StreamReceiver;
import org.apache.qpid.protonj2.client.StreamReceiverOptions;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.apache.qpid.protonj2.client.test.ImperativeClientTestCase;
import org.apache.qpid.protonj2.test.driver.ProtonTestServer;
import org.apache.qpid.protonj2.types.messaging.AmqpValue;
import org.apache.qpid.protonj2.types.transport.ConnectionError;
import org.apache.qpid.protonj2.types.transport.Role;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests that validate Stream Receiver behavior after a client reconnection.
 */
@Timeout(20)
class ReconnectStreamReceiverTest extends ImperativeClientTestCase {

    @Test
    public void testStreamReceiverRecoversAndDeliveryReceived() throws Exception {
        final byte[] payload = createEncodedMessage(new AmqpValue<>("Hello World"));

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().respond();
            firstPeer.expectFlow();
            firstPeer.dropAfterLastHandler();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withDeliveryTag(new byte[] { 1 })
                                      .withMore(false)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue();
            finalPeer.expectDisposition().withSettled(true).withState().accepted();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            final StreamReceiver receiver = connection.openStreamReceiver("test-queue");
            final StreamDelivery delivery = receiver.receive();

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();

            assertNotNull(delivery);
            assertTrue(delivery.completed());
            assertFalse(delivery.aborted());

            finalPeer.expectDetach().respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            receiver.close();
            connection.closeAsync().get();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testCannotReceiveFromStreamStartedBeforeReconnection() throws Exception {
        final byte[] payload = createEncodedMessage(new AmqpValue<>("Hello World"));

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().respond();
            firstPeer.expectFlow();
            firstPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withDeliveryTag(new byte[] { 1 })
                                      .withMore(true)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue();
            firstPeer.dropAfterLastHandler();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            final StreamReceiver receiver = connection.openStreamReceiver("test-queue");
            final StreamDelivery delivery = receiver.receive();

            firstPeer.waitForScriptToComplete();
            finalPeer.waitForScriptToComplete();

            assertNotNull(delivery);
            assertFalse(delivery.completed());
            assertFalse(delivery.aborted());

            assertThrows(IOException.class, () -> delivery.rawInputStream().read());

            finalPeer.expectDetach().respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            receiver.close();
            connection.closeAsync().get();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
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
            StreamReceiverOptions rcvOpts = new StreamReceiverOptions().autoAccept(false);
            StreamReceiver receiver = connection.openStreamReceiver("test-receiver", rcvOpts);

            StreamDelivery delivery = null;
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
            connection.close();

            assertNotNull(delivery);
        }
    }

    @Test
    public void testUnsettledDeliveryGivenToApplicationNotCountedInRecoveryCredit() throws Exception {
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
            // leaving the first delivery in the applications hands unsettled at the disconnect.
            firstPeer.expectDisposition();
            firstPeer.dropAfterLastHandler(5);
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().withRole(Role.RECEIVER.getValue()).respond();
            // Only the credit that was outstanding at the disconnect should be restored, the message
            // still held by the application was already accounted for when it was given out and the
            // credit window top up logic on future receives will handle granting any additional credit.
            finalPeer.expectFlow().withLinkCredit(8);
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            StreamReceiverOptions rcvOpts = new StreamReceiverOptions().creditWindow(10).autoAccept(false);
            StreamReceiver receiver = connection.openStreamReceiver("test-queue", rcvOpts);

            StreamDelivery firstDelivery = receiver.receive(10, TimeUnit.SECONDS);
            StreamDelivery secondDelivery = receiver.receive(10, TimeUnit.SECONDS);

            assertNotNull(firstDelivery);
            assertNotNull(secondDelivery);

            secondDelivery.accept();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);

            // Wait for the reconnection to fully recover the link and issue the Flow that
            // grants the recovered credit before any close processing is started.
            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);

            finalPeer.expectDetach().respond();
            finalPeer.expectEnd().respond();
            finalPeer.expectClose().respond();

            receiver.close();
            connection.close();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testStreamDeliveryReadBlockedWhenConnectionDroppedFailsOnRecovery() throws Exception {
        // Truncated encoded message, the delivery remains partial so a read of the stream
        // delivery must wait for data that only the lost connection can ever supply.
        final byte[] payload = Arrays.copyOf(createEncodedMessage(new AmqpValue<>("Hello World")), 8);
        final CountDownLatch firstReadDone = new CountDownLatch(1);
        final CountDownLatch blockedReadDone = new CountDownLatch(1);
        final AtomicReference<Object> readOutcome = new AtomicReference<>();

        try (ProtonTestServer firstPeer = new ProtonTestServer();
             ProtonTestServer finalPeer = new ProtonTestServer()) {

            firstPeer.expectSASLAnonymousConnect();
            firstPeer.expectOpen().respond();
            firstPeer.expectBegin().respond();
            firstPeer.expectAttach().ofReceiver().respond();
            firstPeer.expectFlow();
            firstPeer.remoteTransfer().withHandle(0)
                                      .withDeliveryId(0)
                                      .withDeliveryTag(new byte[] { 1 })
                                      .withMore(true)
                                      .withMessageFormat(0)
                                      .withPayload(payload).queue();
            firstPeer.expectBegin().respond();
            firstPeer.expectEnd().respond();
            firstPeer.start();

            finalPeer.expectSASLAnonymousConnect();
            finalPeer.expectOpen().respond();
            finalPeer.expectBegin().respond();
            finalPeer.expectAttach().ofReceiver().respond();
            finalPeer.expectFlow();
            finalPeer.start();

            final URI primaryURI = firstPeer.getServerURI();
            final URI backupURI = finalPeer.getServerURI();

            ConnectionOptions options = new ConnectionOptions();
            options.reconnectOptions().reconnectEnabled(true);
            options.reconnectOptions().addReconnectLocation(backupURI.getHost(), backupURI.getPort());

            Client container = Client.create();
            Connection connection = container.connect(primaryURI.getHost(), primaryURI.getPort(), options);
            StreamReceiver receiver = connection.openStreamReceiver("test-queue");

            StreamDelivery delivery = receiver.receive(5, TimeUnit.SECONDS);
            assertNotNull(delivery, "Should have received a delivery of the partial transfer");
            assertFalse(delivery.completed(), "Delivery should still be partial at this point");

            ForkJoinPool.commonPool().execute(() -> {
                try {
                    InputStream stream = delivery.rawInputStream();
                    firstReadDone.countDown();

                    // Drain the bytes delivered by the partial transfer, the next read then
                    // blocks waiting for more body data of the still incomplete delivery.
                    while (stream.read() != -1) {
                        // Consume all available bytes until the stream blocks.
                    }

                    readOutcome.set("Stream unexpectedly reached end of stream");
                } catch (IOException | ClientException ex) {
                    readOutcome.set(ex);
                } finally {
                    blockedReadDone.countDown();
                }
            });

            assertTrue(firstReadDone.await(5, TimeUnit.SECONDS), "Stream reader should have been started");

            // Give the reader time to consume the delivered bytes and register its pending
            // read request on the event loop before the connection is dropped underneath it.
            connection.openSession().openFuture().get().close();

            firstPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            firstPeer.dropConnection();

            assertTrue(blockedReadDone.await(5, TimeUnit.SECONDS),
                "Read of a partial stream delivery that was blocked when the connection " +
                "dropped was never failed: " + readOutcome.get());
            assertTrue(readOutcome.get() instanceof IOException,
                "Blocked stream delivery read should fail with the lost delivery: " + readOutcome.get());

            // Await the recovery completing on the new connection before closing so the
            // reconnect attempt is not interrupted by the close processing.
            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
            finalPeer.expectClose().respond();

            connection.closeAsync().get();

            finalPeer.waitForScriptToComplete(5, TimeUnit.SECONDS);
        }
    }
}
