/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.vitess.Vgtid;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.vitess.proto.Vtgate;

import binlogdata.Binlogdata;
import binlogdata.Binlogdata.VEvent;

/**
 * Buffers the {@link VEvent}s of a VStream until a whole transaction (or an event that must be sent
 * right away, such as a DDL or a heartbeat) has been received, then hands them to the
 * {@link MessageDecoder}.
 *
 * <p>Extracted from {@link VitessReplicationConnection} so that the event ordering rules can be
 * unit tested without a running vtgate.
 */
class VStreamResponseObserver implements StreamObserver<Vtgate.VStreamResponse> {

    // Log under the connection's category so existing logging configuration keeps working.
    private static final Logger LOGGER = LoggerFactory.getLogger(VitessReplicationConnection.class);

    private final MessageDecoder messageDecoder;
    private final ReplicationMessageProcessor processor;
    private final AtomicReference<Throwable> error;

    private List<VEvent> bufferedEvents = new ArrayList<>();
    private Vgtid newVgtid;
    private boolean beginEventSeen;
    private boolean commitEventSeen;
    private int numOfRowEvents;
    private int numResponses;
    private boolean isInVStreamCopy;
    // Shards ("keyspace/shard") whose copy is done while other shards of the stream may still be copying.
    private final Set<String> copyCompletedShards = new HashSet<>();

    VStreamResponseObserver(MessageDecoder messageDecoder, ReplicationMessageProcessor processor,
                            AtomicReference<Throwable> error, boolean isInVStreamCopy) {
        this.messageDecoder = messageDecoder;
        this.processor = processor;
        this.error = error;
        this.isInVStreamCopy = isInVStreamCopy;
    }

    @Override
    public void onNext(Vtgate.VStreamResponse response) {
        LOGGER.debug("Received {} VEvents in the VStreamResponse:",
                response.getEventsCount());
        boolean sendNow = false;
        boolean heartbeatReceived = false;
        for (VEvent event : response.getEventsList()) {
            LOGGER.debug("VEvent: {}", event);
            switch (event.getType()) {
                case ROW:
                    numOfRowEvents++;
                    break;
                case VGTID:
                    // We always use the latest VGTID if any.
                    if (newVgtid != null) {
                        if (newVgtid.getRawVgtid().getShardGtidsList().stream().findFirst().map(s -> s.getTablePKsCount() == 0).orElse(false)
                                && event.getVgtid().getShardGtidsList().stream().findFirst().map(s -> 0 < s.getTablePKsCount()).orElse(false)) {
                            LOGGER.info("Received more than one VGTID events during a copy operation and the previous one is {}. Using the latest: {}",
                                    newVgtid.toString(),
                                    event.getVgtid().toString());
                        }
                        else {
                            LOGGER.warn("Received more than one VGTID events and the previous one is {}. Using the latest: {}",
                                    newVgtid.toString(),
                                    event.getVgtid().toString());
                        }
                    }
                    newVgtid = Vgtid.of(event.getVgtid());
                    break;
                case BEGIN:
                    // We should only see BEGIN before seeing COMMIT.
                    if (commitEventSeen) {
                        String msg = "Received BEGIN event after receiving COMMIT event";
                        setError(msg);
                        return;
                    }
                    if (beginEventSeen) {
                        String msg = "Received duplicate BEGIN events";
                        // During a copy operation, we receive the duplicate event once when no record is copied.
                        String eventTypes = bufferedEvents.stream().map(VEvent::getType).map(Objects::toString).collect(Collectors.joining(", "));
                        if (eventTypes.equals("BEGIN, FIELD") || eventTypes.equals("BEGIN, FIELD, VGTID") || eventTypes.equals("COPY_COMPLETED, BEGIN, FIELD")
                                || eventTypes.equals("COPY_COMPLETED, BEGIN, FIELD, VGTID")) {
                            msg += String.format(" during a copy operation. No harm to skip the buffered events. Buffered event types: %s",
                                    eventTypes);
                            LOGGER.info(msg);
                            skipBufferedEvents();
                        }
                        else {
                            setError(msg);
                            return;
                        }
                    }
                    beginEventSeen = true;
                    break;
                case COMMIT:
                    // We should only see COMMIT after seeing BEGIN.
                    if (!beginEventSeen) {
                        String msg = "Received COMMIT event before receiving BEGIN event";
                        setError(msg);
                        return;
                    }
                    if (commitEventSeen) {
                        String msg = "Received duplicate COMMIT events";
                        setError(msg);
                        return;
                    }
                    commitEventSeen = true;
                    messageDecoder.setCommitTimestamp(Instant.ofEpochSecond(event.getTimestamp()));
                    break;
                case DDL:
                case OTHER:
                    // If receiving DDL and OTHER, process them immediately to rotate vgtid in offset.
                    // For example, the response can be:
                    // [VGTID, DDL]. This is an DDL event.
                    // [VGTID, OTHER]. This is the first response if "current" is used as starting gtid.
                    sendNow = true;
                    break;
                case HEARTBEAT:
                    heartbeatReceived = true;
                    // Mark sendNow true since begin/commit events may not have been received for just heartbeat events
                    sendNow = true;
                    break;
            }
            bufferedEvents.add(event);
        }

        numResponses++;

        // We only proceed when we receive a complete transaction after seeing both BEGIN and COMMIT events,
        // OR if sendNow flag is true (meaning we should process buffered events immediately).
        if ((!beginEventSeen || !commitEventSeen) && !sendNow) {
            LOGGER.debug("Received partial transaction: number of responses so far is {}", numResponses);
            return;
        }
        if (numResponses > 1) {
            LOGGER.debug("Processing multi-response transaction: number of responses is {}", numResponses);
        }
        // If there is a heartbeat event we do not want to skip (we want to send the heartbeat)
        if (newVgtid == null && !heartbeatReceived) {
            LOGGER.warn("Skipping because no vgtid is found in buffered event types: {}",
                    bufferedEvents.stream().map(VEvent::getType).map(Objects::toString).collect(Collectors.joining(", ")));
            skipBufferedEvents();
            return;
        }

        // Send the buffered events that belong to the same transaction.
        try {
            int rowEventSeen = 0;
            for (int i = 0; i < bufferedEvents.size(); i++) {
                Binlogdata.VEvent event = bufferedEvents.get(i);
                if (event.getType() == Binlogdata.VEventType.ROW) {
                    rowEventSeen++;
                }
                updateCopyState(event);
                messageDecoder.processMessage(bufferedEvents.get(i), processor, newVgtid, isInVStreamCopy(event));
            }
        }
        catch (InterruptedException e) {
            LOGGER.error("Message processing is interrupted", e);
            // Only propagate the first error
            error.compareAndSet(null, e);
            Thread.currentThread().interrupt();
        }
        finally {
            reset();
        }
    }

    @Override
    public void onError(Throwable t) {
        LOGGER.error("VStream streaming onError. Status: {}", Status.fromThrowable(t), t);
        // Only propagate the first error
        error.compareAndSet(null, t);
        reset();
    }

    @Override
    public void onCompleted() {
        LOGGER.info("VStream streaming completed.");
        reset();
    }

    /**
     * Ends the copy phase of one shard, or of the whole stream, when a {@code COPY_COMPLETED} event is seen.
     * vtgate sends one such event with a keyspace and shard when the copy of that shard is done, and one more
     * without a keyspace and shard when the copy of every shard in the stream is done.
     */
    private void updateCopyState(VEvent event) {
        if (!isInVStreamCopy || event.getType() != Binlogdata.VEventType.COPY_COMPLETED) {
            return;
        }
        if (event.getKeyspace().isEmpty() && event.getShard().isEmpty()) {
            isInVStreamCopy = false;
        }
        else {
            copyCompletedShards.add(shardKey(event));
        }
    }

    private boolean isInVStreamCopy(VEvent event) {
        return isInVStreamCopy && !copyCompletedShards.contains(shardKey(event));
    }

    private static String shardKey(VEvent event) {
        return event.getKeyspace() + "/" + event.getShard();
    }

    /**
     * Drops the buffered events without decoding them, but keeps the end of the copy phase that they may carry.
     */
    private void skipBufferedEvents() {
        bufferedEvents.forEach(this::updateCopyState);
        reset();
    }

    private void reset() {
        bufferedEvents.clear();
        newVgtid = null;
        beginEventSeen = false;
        commitEventSeen = false;
        numOfRowEvents = 0;
        numResponses = 0;
    }

    /**
     * Create and set an error for error handler and reset.
     */
    private void setError(String msg) {
        msg += String.format(". Buffered event types: %s",
                bufferedEvents.stream().map(VEvent::getType).map(Objects::toString).collect(Collectors.joining(", ")));
        LOGGER.error(msg);
        error.compareAndSet(null, new DebeziumException(msg));
        reset();
    }
}
