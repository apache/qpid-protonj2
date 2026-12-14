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
package org.apache.qpid.protonj2.engine.impl;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.Objects;
import java.util.function.Predicate;

import org.apache.qpid.protonj2.buffer.ProtonBuffer;
import org.apache.qpid.protonj2.engine.DeliveryTagGenerator;
import org.apache.qpid.protonj2.engine.EventHandler;
import org.apache.qpid.protonj2.engine.OutgoingDelivery;
import org.apache.qpid.protonj2.engine.Sender;
import org.apache.qpid.protonj2.engine.Session;
import org.apache.qpid.protonj2.engine.util.DeliveryIdTracker;
import org.apache.qpid.protonj2.engine.util.UnsettledMap;
import org.apache.qpid.protonj2.types.transport.Attach;
import org.apache.qpid.protonj2.types.transport.DeliveryState;
import org.apache.qpid.protonj2.types.transport.Detach;
import org.apache.qpid.protonj2.types.transport.Disposition;
import org.apache.qpid.protonj2.types.transport.Flow;
import org.apache.qpid.protonj2.types.transport.Role;
import org.apache.qpid.protonj2.types.transport.Transfer;

/**
 * Proton Sender link implementation.
 */
public class ProtonSender extends ProtonLink<Sender> implements Sender {

    private final ProtonSessionOutgoingWindow sessionWindow;
    private final DeliveryIdTracker currentDeliveryId = new DeliveryIdTracker();
    private final UnsettledMap<ProtonOutgoingDelivery> unsettled =
        new UnsettledMap<ProtonOutgoingDelivery>(ProtonOutgoingDelivery::getDeliveryIdInt);

    private EventHandler<OutgoingDelivery> deliveryUpdatedEventHandler = null;
    private EventHandler<Sender> linkCreditUpdatedHandler = null;

    private boolean sendable;
    private DeliveryTagGenerator autoTagGenerator;
    private OutgoingDelivery current;

    /**
     * Create a new {@link Sender} instance with the given {@link Session} parent.
     *
     *  @param session
     *      The Session that is linked to this sender instance.
     *  @param name
     *      The name assigned to this {@link Sender} link.
     */
    public ProtonSender(ProtonSession session, String name) {
        super(session, name, new ProtonLinkCreditState(0));

        this.sessionWindow = session.getOutgoingWindow();
    }

    @Override
    public Role getRole() {
        return Role.SENDER;
    }

    @Override
    protected ProtonSender self() {
        return this;
    }

    @Override
    public int getCredit() {
        return getCreditState().getCredit();
    }

    @Override
    public boolean isSendable() {
        return sendable = sendable && sessionWindow.isSendable();
    }

    @Override
    public boolean isDraining() {
        return getCreditState().isDrain();
    }

    @Override
    public Sender drained() {
        checkLinkOperable("Cannot report link drained.");

        final ProtonLinkCreditState state = getCreditState();

        if (state.isDrain() && state.hasCredit()) {
            int drained = state.getCredit();

            state.clearCredit();
            state.incrementDeliveryCount(drained);

            session.writeFlow(this);

            state.clearDrain();
        }

        return this;
    }

    @Override
    public Sender disposition(Predicate<OutgoingDelivery> filter, DeliveryState state, boolean settle) {
        checkLinkOperable("Cannot apply disposition");
        Objects.requireNonNull(filter, "Supplied filter cannot be null");

        // Walk the unsettled deliveries directly and drop settled entries through the iterator as
        // that avoids boxing every delivery id just to visit the entries and then searching the map
        // a second time for each delivery that is removed when it is settled.
        Iterator<ProtonOutgoingDelivery> unsettledDeliveries = unsettled.values().iterator();

        while (unsettledDeliveries.hasNext()) {
            ProtonOutgoingDelivery delivery = unsettledDeliveries.next();

            if (filter.test(delivery)) {
                if (state != null) {
                    delivery.localState(state);
                }
                if (settle) {
                    delivery.locallySettled();
                }

                sessionWindow.processDisposition(this, delivery);

                if (settle) {
                    unsettledDeliveries.remove();
                }
            }
        }

        return this;
    }

    @Override
    public Sender settle(Predicate<OutgoingDelivery> filter) {
        disposition(filter, null, true);
        return this;
    }

    @Override
    public OutgoingDelivery current() {
        return current;
    }

    @Override
    public OutgoingDelivery next() {
        checkLinkOperable("Cannot update next delivery");

        if (current != null) {
            throw new IllegalStateException("Current delivery is not complete and cannot be advanced.");
        } else {
            current = new ProtonOutgoingDelivery(this);
            if (autoTagGenerator != null) {
                current.setTag(autoTagGenerator.nextTag());
            }
        }

        return current;
    }

    @SuppressWarnings("unchecked")
    @Override
    public Collection<OutgoingDelivery> unsettled() {
        if (unsettled.isEmpty()) {
            return Collections.EMPTY_LIST;
        } else {
            return Collections.unmodifiableCollection(new ArrayList<>(unsettled.values()));
        }
    }

    @Override
    public boolean hasUnsettled() {
        return !unsettled.isEmpty();
    }

    @Override
    public Sender setDeliveryTagGenerator(DeliveryTagGenerator generator) {
        this.autoTagGenerator = generator;
        return this;
    }

    @Override
    public DeliveryTagGenerator getDeliveryTagGenerator() {
        return autoTagGenerator;
    }

    //----- Handle remote events for this Sender

    @Override
    protected final ProtonSender handleRemoteAttach(Attach attach) {
        return this;
    }

    @Override
    protected final ProtonSender handleRemoteDetach(Detach detach) {
        return this;
    }

    @Override
    protected final ProtonSender handleRemoteDisposition(Disposition disposition, ProtonIncomingDelivery delivery) {
        throw new IllegalStateException("Sender link should never handle disposition for incoming deliveries");
    }

    @Override
    protected final ProtonSender handleRemoteDisposition(Disposition disposition, ProtonOutgoingDelivery delivery) {
        boolean updated = false;

        if (disposition.getState() != null && !disposition.getState().equals(delivery.getRemoteState())) {
            updated = true;
            delivery.remoteState(disposition.getState());
        }

        if (disposition.getSettled() && !delivery.isRemotelySettled()) {
            updated = true;
            delivery.remotelySettled();
        }

        if (updated) {
            delivery.getLink().signalDeliveryStateUpdated(delivery);
        }

        return this;
    }

    @Override
    protected final ProtonIncomingDelivery handleRemoteTransfer(Transfer transfer, ProtonBuffer payload) {
        throw new IllegalArgumentException("Sender end cannot process incoming transfers");
    }

    @Override
    protected final ProtonSender handleRemoteFlow(Flow flow) {
        ProtonLinkCreditState creditState = getCreditState();

        creditState.remoteFlow(flow);

        int existingDeliveryCount = creditState.getDeliveryCount();
        // int casts are expected, credit is a uint and delivery-count is really a uint sequence which wraps, so we
        // just use the truncation and overflows.  Receivers flow might not have any delivery-count, as sender initializes
        // on attach! We initialize to 0 so we can just ignore that.
        int remoteDeliveryCount = (int) flow.getDeliveryCount();
        int newDeliveryCountLimit = remoteDeliveryCount + (int) flow.getLinkCredit();

        long effectiveCredit = 0xFFFFFFFFL & newDeliveryCountLimit - existingDeliveryCount;
        if (effectiveCredit > 0) {
            creditState.updateCredit((int) effectiveCredit);
        } else {
            creditState.updateCredit(0);
        }

        if (isLocallyOpen()) {
            sendable = getCredit() > 0 && sessionWindow.isSendable();

            signalLinkCreditStateUpdated();
        }

        return this;
    }

    ProtonSender handleSessionCreditStateUpdate(ProtonSessionOutgoingWindow protonSessionOutgoingWindow) {
        if (!isLocallyOpen()) {
            // same as for link flows, the sendable state is computed when the link opens locally
            return this;
        }

        final boolean previousSendable = sendable;

        sendable = getCredit() > 0 && sessionWindow.isSendable();

        if (previousSendable != sendable) {
            signalLinkCreditStateUpdated();
        }

        return this;
    }

    @Override
    protected final ProtonSender decorateOutgoingFlow(Flow flow) {
        flow.setLinkCredit(getCredit());
        flow.setHandle(getHandle());
        flow.setDeliveryCount(getCreditState().getDeliveryCount());
        flow.setDrain(isDraining());

        return this;
    }

    //----- Delivery output related access points

    void send(ProtonOutgoingDelivery delivery, ProtonBuffer buffer, boolean complete) {
        checkLinkOperable("Cannot send when link has become inoperable");

        if (isSendable()) {
            if (currentDeliveryId.isEmpty()) {
                currentDeliveryId.set(sessionWindow.getAndIncrementNextDeliveryId());

                delivery.setDeliveryId(currentDeliveryId.longValue());
            }

            if (!delivery.isSettled() && delivery.getTransferCount() == 0) {
                unsettled.put((int) delivery.getDeliveryId(), delivery);
            }

            try {
                sendable = sessionWindow.processSend(this, delivery, buffer, complete) && getCredit() > 0;
            } finally {
                if (complete && (buffer == null || !buffer.isReadable())) {
                    delivery.markComplete();
                    currentDeliveryId.reset();
                    current = null;
                    getCreditState().incrementDeliveryCount();
                    getCreditState().decrementCredit();

                    if (getCredit() == 0) {
                        sendable = false;
                        getCreditState().clearDrain();
                    }
                }
            }
        }
    }

    void disposition(ProtonOutgoingDelivery delivery) {
        if (!delivery.isRemotelySettled()) {
            checkLinkOperable("Cannot set a disposition");
        }

        try {
            sessionWindow.processDisposition(this, delivery);
        } finally {
            if (delivery.isSettled()) {
                unsettled.remove((int) delivery.getDeliveryId());
            }
        }
    }

    void abort(ProtonOutgoingDelivery delivery) {
        checkLinkOperable("Cannot abort Transfer");

        try {
            if (delivery.getTransferCount() > 0) {
                sessionWindow.processAbort(this, delivery);
            }
        } finally {
            unsettled.remove((int) delivery.getDeliveryId());
            currentDeliveryId.reset();
            current = null;
        }
    }

    //----- Sender event handlers

    @Override
    public Sender creditStateUpdateHandler(EventHandler<Sender> handler) {
        this.linkCreditUpdatedHandler = handler;
        return this;
    }

    Sender signalLinkCreditStateUpdated() {
        if (linkCreditUpdatedHandler != null) {
            linkCreditUpdatedHandler.handle(this);
        }

        return this;
    }

    @Override
    public Sender deliveryStateUpdatedHandler(EventHandler<OutgoingDelivery> handler) {
        this.deliveryUpdatedEventHandler = handler;
        return this;
    }

    Sender signalDeliveryStateUpdated(ProtonOutgoingDelivery delivery) {
        if (delivery.deliveryStateUpdatedHandler() != null) {
            delivery.deliveryStateUpdatedHandler().handle(delivery);
        } else if (deliveryUpdatedEventHandler != null) {
            deliveryUpdatedEventHandler.handle(delivery);
        }

        return this;
    }

    //----- Internal routing and state management

    @Override
    protected void transitionedToLocallyOpened() {
        localAttach.setInitialDeliveryCount(currentDeliveryId.longValue());
        sendable = getCredit() > 0 && sessionWindow.isSendable();
    }

    @Override
    protected void transitionedToLocallyDetached() {
        sendable = false;
    }

    @Override
    protected void transitionedToLocallyClosed() {
        sendable = false;
    }

    @Override
    protected void transitionToRemotelyDetached() {
        sendable = false;
    }

    @Override
    protected void transitionToRemotelyClosed() {
        sendable = false;
    }

    @Override
    protected void transitionToParentLocallyClosed() {
        sendable = false;
    }

    @Override
    protected void transitionToParentRemotelyClosed() {
        sendable = false;
    }
}
