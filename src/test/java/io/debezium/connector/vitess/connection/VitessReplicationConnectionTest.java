/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.vitess.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import io.debezium.connector.vitess.TestHelper;
import io.debezium.connector.vitess.Vgtid;
import io.debezium.connector.vitess.VitessConnectorConfig;
import io.debezium.doc.FixFor;
import io.debezium.junit.logging.LogInterceptor;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.vitess.proto.Vtgate;
import io.vitess.proto.grpc.VitessGrpc;

import binlogdata.Binlogdata;

public class VitessReplicationConnectionTest {

    @Test
    public void shouldQuoteIdentifier() {
        VitessReplicationConnection connection = new VitessReplicationConnection(
                new VitessConnectorConfig(TestHelper.defaultConfig().build()), null);
        assertThat(connection.quoteIdentifier("keyspace")).isEqualTo("`keyspace`");
        assertThat(connection.quoteIdentifier("tenant-a")).isEqualTo("`tenant-a`");
        assertThat(connection.quoteIdentifier("weird`name")).isEqualTo("`weird``name`");
    }

    @Test
    @FixFor("debezium/dbz#2545")
    public void shouldCloseWithoutEverConnecting() {
        VitessReplicationConnection connection = new VitessReplicationConnection(
                new VitessConnectorConfig(TestHelper.defaultConfig().build()), null);
        assertThatNoException().isThrownBy(connection::close);
    }

    @Test
    @FixFor("debezium/dbz#2546")
    public void shouldBuildVgtidFromExplicitEmptyVgtidWithShards() {
        // Build the empty string at runtime so it is an equal-but-distinct instance of
        // Vgtid.EMPTY_GTID, like a value parsed from user configuration.
        String explicitEmptyVgtid = new StringBuilder().toString();
        VitessConnectorConfig config = new VitessConnectorConfig(TestHelper.defaultConfig()
                .with(VitessConnectorConfig.SNAPSHOT_MODE, VitessConnectorConfig.SnapshotMode.NEVER.getValue())
                .with(VitessConnectorConfig.SHARD, "-80")
                .with(VitessConnectorConfig.VGTID, explicitEmptyVgtid)
                .build());

        Vgtid vgtid = VitessReplicationConnection.defaultVgtid(config);

        assertThat(vgtid.getShardGtids()).hasSize(1);
        assertThat(vgtid.getShardGtids().get(0).getShard()).isEqualTo("-80");
        assertThat(vgtid.getShardGtids().get(0).getGtid()).isEqualTo(Vgtid.EMPTY_GTID);
    }

    @Test
    @FixFor("debezium/dbz#1101")
    public void shouldLogAddressOfVtgateFailingBeforeAnyResponse() throws Exception {
        assertVtgateAddressIsLogged((request, responses) -> responses.onError(
                Status.UNAVAILABLE.withDescription("vtgate is shutting down").asRuntimeException()));
    }

    @Test
    @FixFor("debezium/dbz#1101")
    public void shouldLogAddressOfVtgateWhenStreamStartsAndWhenItFails() throws Exception {
        CountDownLatch addressLogged = new CountDownLatch(1);
        assertVtgateAddressIsLogged((request, responses) -> {
            responses.onNext(Vtgate.VStreamResponse.newBuilder()
                    .addEvents(Binlogdata.VEvent.newBuilder().setType(Binlogdata.VEventType.HEARTBEAT))
                    .build());
            try {
                // Keep the stream open until the vtgate address is logged, so it is logged before any error.
                addressLogged.await(10, TimeUnit.SECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            responses.onError(Status.UNAVAILABLE.withDescription("vtgate is shutting down").asRuntimeException());
        }, logInterceptor -> {
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> logInterceptor.containsMessage("VStream is served by vtgate"));
            addressLogged.countDown();
        });
    }

    private void assertVtgateAddressIsLogged(VStreamHandler handler) throws Exception {
        assertVtgateAddressIsLogged(handler, logInterceptor -> {
        });
    }

    private void assertVtgateAddressIsLogged(VStreamHandler handler, Consumer<LogInterceptor> whileStreaming) throws Exception {
        Server vtgate = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(new VitessGrpc.VitessImplBase() {
                    @Override
                    public void vStream(Vtgate.VStreamRequest request, StreamObserver<Vtgate.VStreamResponse> responses) {
                        handler.handle(request, responses);
                    }
                })
                .build()
                .start();
        VitessReplicationConnection connection = new VitessReplicationConnection(new VitessConnectorConfig(TestHelper.defaultConfig()
                .with(VitessConnectorConfig.VTGATE_HOST, "127.0.0.1")
                .with(VitessConnectorConfig.VTGATE_PORT, vtgate.getPort())
                .build()), null);
        LogInterceptor logInterceptor = new LogInterceptor(VitessReplicationConnection.class);
        try {
            AtomicReference<Throwable> error = new AtomicReference<>();
            connection.startStreaming(Vgtid.of(Binlogdata.VGtid.newBuilder()
                    .addShardGtids(Binlogdata.ShardGtid.newBuilder()
                            .setKeyspace(TestHelper.TEST_UNSHARDED_KEYSPACE)
                            .setShard(TestHelper.TEST_SHARD)
                            .setGtid(Vgtid.CURRENT_GTID))
                    .build()), (message, vgtid) -> {
                    }, error);
            whileStreaming.accept(logInterceptor);

            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> error.get() != null);

            // InetSocketAddress prints as "/127.0.0.1:<port>" or "127.0.0.1/127.0.0.1:<port>" depending on the platform
            String vtgateAddress = "127.0.0.1:" + vtgate.getPort();
            assertThat(Status.fromThrowable(error.get()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            // Other tests may log from their own streams at the same time, so look for this vtgate's lines only
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("VStream is served by vtgate "))
                    .anySatisfy(entry -> assertThat(entry).endsWith("/" + vtgateAddress));
            assertThat(logInterceptor.getLogEntriesThatContainsMessage("VStream streaming onError from vtgate "))
                    .anySatisfy(entry -> assertThat(entry).contains("/" + vtgateAddress + ". Status: Status{code=UNAVAILABLE"));
        }
        finally {
            logInterceptor.close();
            connection.close();
            vtgate.shutdownNow();
        }
    }

    @FunctionalInterface
    private interface VStreamHandler {
        void handle(Vtgate.VStreamRequest request, StreamObserver<Vtgate.VStreamResponse> responses);
    }

}
