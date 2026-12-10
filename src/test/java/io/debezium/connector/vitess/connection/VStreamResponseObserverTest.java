/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.connector.vitess.Vgtid;
import io.debezium.connector.vitess.VgtidTest;
import io.debezium.doc.FixFor;
import io.grpc.Status;
import io.vitess.proto.Vtgate;

import binlogdata.Binlogdata.ShardGtid;
import binlogdata.Binlogdata.VEvent;
import binlogdata.Binlogdata.VEventType;
import binlogdata.Binlogdata.VGtid;

/**
 * Unit tests for the event buffering and ordering rules of {@link VStreamResponseObserver}.
 */
public class VStreamResponseObserverTest {

    private static final String GTID_1 = "MySQL56/a790d864-9ba1-11ea-99f6-0242ac11000a:1-100";
    private static final String GTID_2 = "MySQL56/a790d864-9ba1-11ea-99f6-0242ac11000a:1-101";
    private static final String SHARD_1 = "-80";
    private static final String SHARD_2 = "80-";

    private final RecordingDecoder decoder = new RecordingDecoder();
    private final AtomicReference<Throwable> error = new AtomicReference<>();

    @AfterEach
    public void clearInterruptFlag() {
        Thread.interrupted();
    }

    @Test
    public void shouldProcessTransactionReceivedInOneResponse() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(vgtid(GTID_1), event(VEventType.BEGIN), event(VEventType.FIELD), event(VEventType.ROW), commit(1000L)));

        assertThat(error.get()).isNull();
        assertThat(decoder.types()).containsExactly(VEventType.VGTID, VEventType.BEGIN, VEventType.FIELD, VEventType.ROW, VEventType.COMMIT);
        assertThat(decoder.vgtids()).containsOnly(Vgtid.of(rawVgtid(GTID_1)));
        assertThat(decoder.commitTimestamp).isEqualTo(Instant.ofEpochSecond(1000L));
    }

    @Test
    public void shouldBufferTransactionSplitAcrossResponses() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.FIELD), event(VEventType.ROW)));
        assertThat(decoder.calls).isEmpty();

        observer.onNext(response(event(VEventType.ROW), vgtid(GTID_1), commit(1000L)));

        assertThat(error.get()).isNull();
        assertThat(decoder.types()).containsExactly(
                VEventType.BEGIN, VEventType.FIELD, VEventType.ROW, VEventType.ROW, VEventType.VGTID, VEventType.COMMIT);
        assertThat(decoder.vgtids()).containsOnly(Vgtid.of(rawVgtid(GTID_1)));
    }

    @Test
    public void shouldUseLatestVgtidWhenMoreThanOneIsReceived() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(vgtid(GTID_1), event(VEventType.BEGIN), event(VEventType.ROW), vgtid(GTID_2), commit(1000L)));

        assertThat(error.get()).isNull();
        assertThat(decoder.vgtids()).containsOnly(Vgtid.of(rawVgtid(GTID_2)));
    }

    @Test
    public void shouldProcessDdlImmediately() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(vgtid(GTID_1), event(VEventType.DDL)));

        assertThat(error.get()).isNull();
        assertThat(decoder.types()).containsExactly(VEventType.VGTID, VEventType.DDL);
    }

    @Test
    public void shouldProcessHeartbeatWithoutVgtid() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(event(VEventType.HEARTBEAT)));

        assertThat(error.get()).isNull();
        assertThat(decoder.types()).containsExactly(VEventType.HEARTBEAT);
        assertThat(decoder.calls.get(0).vgtid).isNull();
    }

    @Test
    public void shouldSkipCompleteTransactionWithoutVgtid() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.ROW), commit(1000L)));
        assertThat(error.get()).isNull();
        assertThat(decoder.calls).isEmpty();

        // The skipped events must not leak into the next transaction.
        observer.onNext(response(vgtid(GTID_1), event(VEventType.BEGIN), event(VEventType.ROW), commit(1001L)));
        assertThat(decoder.types()).containsExactly(VEventType.VGTID, VEventType.BEGIN, VEventType.ROW, VEventType.COMMIT);
    }

    @Test
    public void shouldPassCopyFlagUntilCopyCompleted() {
        VStreamResponseObserver observer = observer(true);

        observer.onNext(response(vgtid(GTID_1), event(VEventType.BEGIN), event(VEventType.FIELD), event(VEventType.ROW), commit(1000L)));
        observer.onNext(response(vgtid(GTID_2), event(VEventType.COPY_COMPLETED), event(VEventType.DDL)));
        observer.onNext(response(vgtid(GTID_2), event(VEventType.BEGIN), event(VEventType.FIELD), event(VEventType.ROW), commit(1001L)));

        assertThat(error.get()).isNull();
        assertThat(decoder.copyFlags()).containsExactly(
                // first transaction is still part of the copy phase
                true, true, true, true, true,
                // the flag flips on the COPY_COMPLETED event itself
                true, false, false,
                // events after the copy phase
                false, false, false, false, false);
    }

    @Test
    @FixFor("debezium/dbz#1887")
    public void shouldSkipDuplicateBeginAfterCopyCompletedWithVgtid() {
        VStreamResponseObserver observer = observer(true);

        // Buffered without a COMMIT, then a new transaction starts in the next response.
        observer.onNext(response(event(VEventType.COPY_COMPLETED), event(VEventType.BEGIN), event(VEventType.FIELD), vgtid(GTID_1)));
        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.ROW), vgtid(GTID_2), commit(1000L)));

        assertThat(error.get()).isNull();
        assertThat(decoder.types()).containsExactly(VEventType.BEGIN, VEventType.ROW, VEventType.VGTID, VEventType.COMMIT);
        assertThat(decoder.vgtids()).containsOnly(Vgtid.of(rawVgtid(GTID_2)));
        // The skipped COPY_COMPLETED event still ends the copy phase.
        assertThat(decoder.copyFlags()).containsOnly(false);
    }

    @Test
    public void shouldEndCopyOnlyForShardWhoseCopyCompleted() {
        VStreamResponseObserver observer = observer(true);

        // vtgate sends a COPY_COMPLETED event with a keyspace and shard when the copy of that shard is done ...
        observer.onNext(response(vgtid(GTID_1), copyCompleted(SHARD_1)));
        observer.onNext(response(transaction(SHARD_1, GTID_1)));
        observer.onNext(response(transaction(SHARD_2, GTID_1)));

        assertThat(error.get()).isNull();
        assertThat(decoder.fieldCopyFlags()).containsExactly(false, true);

        // ... and one more without a keyspace and shard when the copy of every shard is done.
        observer.onNext(response(vgtid(GTID_2), copyCompleted(SHARD_2), event(VEventType.COPY_COMPLETED)));
        observer.onNext(response(transaction(SHARD_2, GTID_2)));

        assertThat(error.get()).isNull();
        assertThat(decoder.fieldCopyFlags()).containsExactly(false, true, false);
    }

    @Test
    public void shouldKeepShardCopyCompletedWhenSkippingDuplicateBegin() {
        VStreamResponseObserver observer = observer(true);

        // The other shard sends an empty copy batch right after the copy of the first shard is done.
        observer.onNext(response(copyCompleted(SHARD_1), shardEvent(VEventType.BEGIN, SHARD_2), shardEvent(VEventType.FIELD, SHARD_2)));
        observer.onNext(response(shardEvent(VEventType.BEGIN, SHARD_2), shardEvent(VEventType.FIELD, SHARD_2),
                shardEvent(VEventType.ROW, SHARD_2), vgtid(GTID_1), commit(1000L)));
        observer.onNext(response(transaction(SHARD_1, GTID_2)));

        assertThat(error.get()).isNull();
        assertThat(decoder.fieldCopyFlags()).containsExactly(true, false);
    }

    @Test
    public void shouldKeepCopyCompletedWhenSkippingTransactionWithoutVgtid() {
        VStreamResponseObserver observer = observer(true);

        observer.onNext(response(event(VEventType.COPY_COMPLETED), event(VEventType.BEGIN), event(VEventType.ROW), commit(1000L)));
        assertThat(decoder.calls).isEmpty();

        observer.onNext(response(transaction(SHARD_1, GTID_1)));

        assertThat(error.get()).isNull();
        assertThat(decoder.fieldCopyFlags()).containsExactly(false);
    }

    @Test
    public void shouldSkipDuplicateBeginForEmptyCopyBatch() {
        VStreamResponseObserver observer = observer(true);

        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.FIELD)));
        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.ROW), vgtid(GTID_1), commit(1000L)));

        assertThat(error.get()).isNull();
        assertThat(decoder.types()).containsExactly(VEventType.BEGIN, VEventType.ROW, VEventType.VGTID, VEventType.COMMIT);
    }

    @Test
    public void shouldFailOnDuplicateBeginOutsideCopy() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.ROW)));
        observer.onNext(response(event(VEventType.BEGIN), event(VEventType.ROW), vgtid(GTID_1), commit(1000L)));

        assertThat(error.get())
                .isInstanceOf(DebeziumException.class)
                .hasMessage("Received duplicate BEGIN events. Buffered event types: BEGIN, ROW");
        assertThat(decoder.calls).isEmpty();
    }

    @Test
    public void shouldFailOnCommitBeforeBegin() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(vgtid(GTID_1), commit(1000L)));

        assertThat(error.get())
                .isInstanceOf(DebeziumException.class)
                .hasMessage("Received COMMIT event before receiving BEGIN event. Buffered event types: VGTID");
        assertThat(decoder.calls).isEmpty();
    }

    @Test
    public void shouldFailOnBeginAfterCommit() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(event(VEventType.BEGIN), commit(1000L), event(VEventType.BEGIN)));

        assertThat(error.get())
                .isInstanceOf(DebeziumException.class)
                .hasMessage("Received BEGIN event after receiving COMMIT event. Buffered event types: BEGIN, COMMIT");
        assertThat(decoder.calls).isEmpty();
    }

    @Test
    public void shouldFailOnDuplicateCommit() {
        VStreamResponseObserver observer = observer(false);

        observer.onNext(response(event(VEventType.BEGIN), commit(1000L), commit(1001L)));

        assertThat(error.get())
                .isInstanceOf(DebeziumException.class)
                .hasMessage("Received duplicate COMMIT events. Buffered event types: BEGIN, COMMIT");
        assertThat(decoder.calls).isEmpty();
    }

    @Test
    public void shouldKeepOnlyFirstError() {
        VStreamResponseObserver observer = observer(false);
        RuntimeException first = Status.UNAVAILABLE.asRuntimeException();

        observer.onError(first);
        observer.onNext(response(vgtid(GTID_1), commit(1000L)));

        assertThat(error.get()).isSameAs(first);
    }

    @Test
    public void shouldPropagateInterruptAndDropBufferedEvents() {
        VStreamResponseObserver observer = observer(false);
        decoder.interruptOnCall = 2;

        observer.onNext(response(vgtid(GTID_1), event(VEventType.BEGIN), event(VEventType.ROW), commit(1000L)));

        assertThat(error.get()).isInstanceOf(InterruptedException.class);
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        assertThat(decoder.types()).containsExactly(VEventType.VGTID);
        Thread.interrupted();

        // The interrupted transaction is not replayed with the next one.
        decoder.interruptOnCall = -1;
        observer.onNext(response(vgtid(GTID_2), event(VEventType.BEGIN), event(VEventType.ROW), commit(1001L)));
        assertThat(decoder.types()).containsExactly(
                VEventType.VGTID, VEventType.VGTID, VEventType.BEGIN, VEventType.ROW, VEventType.COMMIT);
    }

    private VStreamResponseObserver observer(boolean isInVStreamCopy) {
        return new VStreamResponseObserver(decoder, (message, newVgtid) -> {
        }, error, isInVStreamCopy);
    }

    private static Vtgate.VStreamResponse response(VEvent... events) {
        return Vtgate.VStreamResponse.newBuilder().addAllEvents(Arrays.asList(events)).build();
    }

    private static VEvent event(VEventType type) {
        return VEvent.newBuilder().setType(type).build();
    }

    private static VEvent shardEvent(VEventType type, String shard) {
        return VEvent.newBuilder().setType(type).setKeyspace(VgtidTest.TEST_KEYSPACE).setShard(shard).build();
    }

    private static VEvent copyCompleted(String shard) {
        return shardEvent(VEventType.COPY_COMPLETED, shard);
    }

    /**
     * A transaction of one shard, with the FIELD event whose copy flag decides how ENUM and SET values are read.
     */
    private static VEvent[] transaction(String shard, String gtid) {
        return new VEvent[]{ vgtid(gtid), shardEvent(VEventType.BEGIN, shard), shardEvent(VEventType.FIELD, shard),
                shardEvent(VEventType.ROW, shard), commit(1000L) };
    }

    private static VEvent commit(long timestampSeconds) {
        return VEvent.newBuilder().setType(VEventType.COMMIT).setTimestamp(timestampSeconds).build();
    }

    private static VEvent vgtid(String gtid) {
        return VEvent.newBuilder().setType(VEventType.VGTID).setVgtid(rawVgtid(gtid)).build();
    }

    private static VGtid rawVgtid(String gtid) {
        return VGtid.newBuilder()
                .addShardGtids(ShardGtid.newBuilder()
                        .setKeyspace(VgtidTest.TEST_KEYSPACE)
                        .setShard(VgtidTest.TEST_SHARD)
                        .setGtid(gtid)
                        .build())
                .build();
    }

    private static final class DecodedEvent {
        private final VEventType type;
        private final Vgtid vgtid;
        private final boolean isInVStreamCopy;

        private DecodedEvent(VEventType type, Vgtid vgtid, boolean isInVStreamCopy) {
            this.type = type;
            this.vgtid = vgtid;
            this.isInVStreamCopy = isInVStreamCopy;
        }
    }

    /**
     * Records what the observer hands to the decoder, instead of decoding it.
     */
    private static final class RecordingDecoder implements MessageDecoder {
        private final List<DecodedEvent> calls = new ArrayList<>();
        private Instant commitTimestamp;
        private int interruptOnCall = -1;

        @Override
        public void processMessage(VEvent event, ReplicationMessageProcessor processor, Vgtid newVgtid, boolean isInVStreamCopy)
                throws InterruptedException {
            if (calls.size() + 1 == interruptOnCall) {
                throw new InterruptedException("interrupted by test");
            }
            calls.add(new DecodedEvent(event.getType(), newVgtid, isInVStreamCopy));
        }

        @Override
        public void setCommitTimestamp(Instant commitTimestamp) {
            this.commitTimestamp = commitTimestamp;
        }

        private List<VEventType> types() {
            return calls.stream().map(c -> c.type).collect(Collectors.toList());
        }

        private List<Vgtid> vgtids() {
            return calls.stream().map(c -> c.vgtid).collect(Collectors.toList());
        }

        private List<Boolean> copyFlags() {
            return calls.stream().map(c -> c.isInVStreamCopy).collect(Collectors.toList());
        }

        private List<Boolean> fieldCopyFlags() {
            return calls.stream().filter(c -> c.type == VEventType.FIELD).map(c -> c.isInVStreamCopy).collect(Collectors.toList());
        }
    }
}
