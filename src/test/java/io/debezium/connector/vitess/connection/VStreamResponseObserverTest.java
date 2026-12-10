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

import com.google.protobuf.ByteString;

import io.debezium.DebeziumException;
import io.debezium.connector.vitess.Vgtid;
import io.debezium.connector.vitess.VgtidTest;
import io.debezium.doc.FixFor;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.util.Loggings;
import io.grpc.Status;
import io.vitess.proto.Query;
import io.vitess.proto.Vtgate;

import binlogdata.Binlogdata.ShardGtid;
import binlogdata.Binlogdata.TableLastPK;
import binlogdata.Binlogdata.VEvent;
import binlogdata.Binlogdata.VEventType;
import binlogdata.Binlogdata.VGtid;
import ch.qos.logback.classic.Level;

/**
 * Unit tests for the event buffering and ordering rules of {@link VStreamResponseObserver}.
 */
public class VStreamResponseObserverTest {

    private static final String GTID_1 = "MySQL56/a790d864-9ba1-11ea-99f6-0242ac11000a:1-100";
    private static final String GTID_2 = "MySQL56/a790d864-9ba1-11ea-99f6-0242ac11000a:1-101";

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
    public void shouldRedactLastPrimaryKeysWhenLoggingVgtids() {
        String lastPk = "customer-4711";
        LogInterceptor logInterceptor = new LogInterceptor(VitessReplicationConnection.class);
        try {
            LogInterceptor.changeLoggerLevel(Loggings.class.getName(), Level.INFO);

            // During a copy operation: logged at INFO
            observer(true).onNext(response(vgtid(GTID_1), vgtidWithLastPk(GTID_1, lastPk), event(VEventType.DDL)));
            // Outside a copy operation: logged at WARN
            observer(false).onNext(response(vgtidWithLastPk(GTID_1, lastPk), vgtidWithLastPk(GTID_2, lastPk), event(VEventType.DDL)));

            assertThat(logInterceptor.containsMessage(lastPk)).isFalse();
            assertThat(logInterceptor.containsMessage("Received more than one VGTID events during a copy operation")).isTrue();
            assertThat(logInterceptor.containsWarnMessage("Received more than one VGTID events and the previous one is [REDACTED]")).isTrue();

            // Sensitive values are only logged when TRACE is enabled for Loggings
            LogInterceptor.changeLoggerLevel(Loggings.class.getName(), Level.TRACE);
            observer(false).onNext(response(vgtidWithLastPk(GTID_1, lastPk), vgtidWithLastPk(GTID_2, lastPk), event(VEventType.DDL)));
            assertThat(logInterceptor.containsMessage(lastPk)).isTrue();
        }
        finally {
            LogInterceptor.changeLoggerLevel(Loggings.class.getName(), Level.INFO);
            logInterceptor.close();
        }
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

    private static VEvent commit(long timestampSeconds) {
        return VEvent.newBuilder().setType(VEventType.COMMIT).setTimestamp(timestampSeconds).build();
    }

    private static VEvent vgtid(String gtid) {
        return VEvent.newBuilder().setType(VEventType.VGTID).setVgtid(rawVgtid(gtid)).build();
    }

    private static VEvent vgtidWithLastPk(String gtid, String lastPk) {
        TableLastPK tableLastPK = TableLastPK.newBuilder()
                .setTableName("customers")
                .setLastpk(Query.QueryResult.newBuilder()
                        .addFields(Query.Field.newBuilder().setName("id").setType(Query.Type.VARCHAR))
                        .addRows(Query.Row.newBuilder()
                                .addLengths(lastPk.length())
                                .setValues(ByteString.copyFromUtf8(lastPk))))
                .build();
        VGtid vgtid = rawVgtid(gtid).toBuilder()
                .setShardGtids(0, rawVgtid(gtid).getShardGtids(0).toBuilder().addTablePKs(tableLastPK))
                .build();
        return VEvent.newBuilder().setType(VEventType.VGTID).setVgtid(vgtid).build();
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
    }
}
