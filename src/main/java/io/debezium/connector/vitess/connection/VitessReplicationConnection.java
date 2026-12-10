/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.vitess.Vgtid;
import io.debezium.connector.vitess.VitessConnector;
import io.debezium.connector.vitess.VitessConnectorConfig;
import io.debezium.connector.vitess.VitessDatabaseSchema;
import io.debezium.connector.vitess.VitessMetadata;
import io.debezium.connector.vitess.pipeline.txmetadata.ShardEpochMap;
import io.debezium.util.Strings;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.vitess.client.Proto;
import io.vitess.client.grpc.StaticAuthCredentials;
import io.vitess.proto.Topodata;
import io.vitess.proto.Vtgate;
import io.vitess.proto.grpc.VitessGrpc;

import binlogdata.Binlogdata;

/**
 * Connection to VTGate to replication messages. Also connect to VTCtld to get the latest {@link
 * Vgtid} if no previous offset exists.
 */
public class VitessReplicationConnection implements ReplicationConnection {

    private static final Logger LOGGER = LoggerFactory.getLogger(VitessReplicationConnection.class);

    private final MessageDecoder messageDecoder;
    private final VitessConnectorConfig config;
    // Channel closing is invoked from the change-event-source-coordinator thread
    private final AtomicReference<ManagedChannel> managedChannel = new AtomicReference<>();

    public VitessReplicationConnection(VitessConnectorConfig config, VitessDatabaseSchema schema) {
        this.messageDecoder = new VStreamOutputMessageDecoder(schema);
        this.config = config;
    }

    /**
     * Execute SQL statement via vtgate gRPC.
     * @param sqlStatement The SQL statement to be executed
     * @throws StatusRuntimeException if the connection is not valid, or SQL statement can not be successfully exected
     */
    public Vtgate.ExecuteResponse execute(String sqlStatement) {
        LOGGER.debug("Executing sqlStament {}", sqlStatement);
        ManagedChannel channel = replaceManagedChannel();

        Vtgate.ExecuteRequest request = Vtgate.ExecuteRequest.newBuilder()
                .setQuery(Proto.bindQuery(sqlStatement, Collections.emptyMap()))
                .build();
        return newBlockingStub(channel).execute(request);
    }

    public Vtgate.ExecuteResponse execute(String sqlStatement, String shard) {
        LOGGER.info("Executing sqlStament {}", sqlStatement);
        ManagedChannel channel = replaceManagedChannel();

        String target = String.format("%s:%s@%s", config.getKeyspace(), shard, config.getTabletType());
        Vtgate.Session session = Vtgate.Session.newBuilder().setTargetString(target).setAutocommit(true).build();
        LOGGER.debug("Autocommit {}", session.getAutocommit());
        Vtgate.ExecuteRequest request = Vtgate.ExecuteRequest.newBuilder()
                .setQuery(Proto.bindQuery(sqlStatement, Collections.emptyMap()))
                .setSession(session)
                .build();
        return newBlockingStub(channel).execute(request);
    }

    /**
     * Quote an identifier (e.g. a keyspace or table name) so it can be safely interpolated into
     * SQL sent to vtgate: wrap it in backticks and escape any embedded backtick by doubling it.
     * Required because keyspace/table names can legally contain characters that are not valid
     * in bare MySQL identifiers (e.g. hyphens).
     */
    public String quoteIdentifier(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    @Override
    public void startStreaming(
                               Vgtid vgtid, ReplicationMessageProcessor processor, AtomicReference<Throwable> error) {
        Objects.requireNonNull(vgtid);

        ManagedChannel channel = replaceManagedChannel();

        VtgateAddressInterceptor vtgateAddressInterceptor = new VtgateAddressInterceptor();
        VitessGrpc.VitessStub stub = newStub(channel).withInterceptors(vtgateAddressInterceptor);

        Map<String, String> grpcHeaders = config.getGrpcHeaders();
        if (!grpcHeaders.isEmpty()) {
            LOGGER.info("Setting VStream gRPC headers: {}", grpcHeaders);
            Metadata metadata = new Metadata();
            for (Map.Entry<String, String> entry : grpcHeaders.entrySet()) {
                metadata.put(Metadata.Key.of(entry.getKey(), Metadata.ASCII_STRING_MARSHALLER), entry.getValue());
            }
            ClientInterceptor attachHeadersInterceptor = MetadataUtils.newAttachHeadersInterceptor(metadata);
            stub = stub.withInterceptors(attachHeadersInterceptor);
        }

        StreamObserver<Vtgate.VStreamResponse> responseObserver = new VStreamResponseObserver(
                messageDecoder, processor, error, vgtid.willTriggerVStreamCopy(), vtgateAddressInterceptor::remoteAddress);

        Vtgate.VStreamFlags.Builder vStreamFlagsBuilder = Vtgate.VStreamFlags.newBuilder()
                .setStopOnReshard(config.getStopOnReshard())
                .setExcludeKeyspaceFromTableName(config.getExcludeKeyspaceFromTableName())
                .setHeartbeatInterval(getHeartbeatSeconds())
                .setStreamKeyspaceHeartbeats(config.getStreamKeyspaceHeartbeats())
                .setCellPreference(config.getCellPreference().getValue());

        if (!Strings.isNullOrEmpty(config.getCells())) {
            vStreamFlagsBuilder.setCells(config.getCells());
        }

        if (!Strings.isNullOrEmpty(config.getConfig().getString(CommonConnectorConfig.SNAPSHOT_MODE_TABLES))) {
            final List<String> allTables = new VitessMetadata(config).getTables();
            List<String> tablesToCopy = VitessConnector.getTablesToCopyByPrefix(config, allTables);
            vStreamFlagsBuilder.addAllTablesToCopy(tablesToCopy);
        }
        Vtgate.VStreamFlags vStreamFlags = vStreamFlagsBuilder.build();

        // Add filtering for whitelist tables
        Binlogdata.Filter.Builder filterBuilder = Binlogdata.Filter.newBuilder();
        if (!Strings.isNullOrEmpty(config.tableIncludeList())) {
            final List<String> allTables = new VitessMetadata(config).getTables();
            List<String> includedTables = VitessConnector.getIncludedTables(config, allTables);
            for (String table : includedTables) {
                String sql = "select * from " + quoteIdentifier(table);
                // See rule in: https://github.com/vitessio/vitess/blob/release-14.0/go/vt/vttablet/tabletserver/vstreamer/planbuilder.go#L316
                Binlogdata.Rule rule = Binlogdata.Rule.newBuilder().setMatch(table).setFilter(sql).build();
                LOGGER.info("Add vstream table filtering: {}", rule.getMatch());
                filterBuilder.addRules(rule);
            }
        }
        // Providing a vgtid MySQL56/19eb2657-abc2-11ea-8ffc-0242ac11000a:1-61 here will make VStream to
        // start receiving row-changes from MySQL56/19eb2657-abc2-11ea-8ffc-0242ac11000a:1-62
        Vtgate.VStreamRequest.Builder vstreamBuilder = Vtgate.VStreamRequest.newBuilder()
                .setVgtid(vgtid.getRawVgtid())
                .setTabletType(
                        toTopodataTabletType(VitessTabletType.valueOf(config.getTabletType())))
                .setFlags(vStreamFlags);
        if (filterBuilder.getRulesCount() > 0) {
            vstreamBuilder.setFilter(filterBuilder);
        }
        Vtgate.VStreamRequest request = vstreamBuilder.build();
        stub.vStream(
                request,
                responseObserver);
        LOGGER.info("Started VStream {}", request);
    }

    private int getHeartbeatSeconds() {
        long secondsLong = config.getHeartbeatInterval().toSeconds();
        if (secondsLong > Integer.MAX_VALUE) {
            LOGGER.warn("Heartbeat interval {} seconds exceeds the maximum value of integer, using max value", secondsLong);
            return Integer.MAX_VALUE;
        }
        else {
            return (int) secondsLong;
        }
    }

    private VitessGrpc.VitessStub newStub(ManagedChannel channel) {
        VitessGrpc.VitessStub stub = VitessGrpc.newStub(channel);
        return withCredentials(stub);
    }

    private VitessGrpc.VitessBlockingStub newBlockingStub(ManagedChannel channel) {
        VitessGrpc.VitessBlockingStub stub = VitessGrpc.newBlockingStub(channel);
        return withCredentials(stub);
    }

    private <T extends AbstractStub<T>> T withCredentials(T stub) {
        if (config.getVtgateUsername() != null && config.getVtgatePassword() != null) {
            LOGGER.info("Use authenticated vtgate grpc.");
            stub = stub.withCallCredentials(new StaticAuthCredentials(config.getVtgateUsername(), config.getVtgatePassword()));
        }
        return stub;
    }

    private ManagedChannel newChannel() {
        ManagedChannel channel = ManagedChannelBuilder.forAddress(config.getVtgateHost(), config.getVtgatePort())
                .defaultLoadBalancingPolicy(config.getGrpcDefaultLoadBalancingPolicy())
                .usePlaintext()
                .maxInboundMessageSize(config.getGrpcMaxInboundMessageSize())
                .keepAliveTime(config.getKeepaliveInterval().toMillis(), TimeUnit.MILLISECONDS)
                .build();
        LOGGER.info("Channel configs - {}:{}, load balancer: {}, max inbound message size: {}, keep alive interval: {}",
                config.getVtgateHost(), config.getVtgatePort(), config.getGrpcDefaultLoadBalancingPolicy(), config.getGrpcMaxInboundMessageSize(),
                config.getKeepaliveInterval());
        return channel;
    }

    /**
     * Create a new channel and make it the tracked channel, shutting down the previously
     * tracked channel (if any) so repeated connects do not leak channels.
     */
    private ManagedChannel replaceManagedChannel() {
        ManagedChannel channel = newChannel();
        ManagedChannel previous = managedChannel.getAndSet(channel);
        if (previous != null) {
            previous.shutdownNow();
        }
        return channel;
    }

    /** Close the gRPC connection to VStream */
    @Override
    public void close() throws Exception {
        LOGGER.info("Closing replication connection");
        ManagedChannel channel = managedChannel.get();
        if (channel == null) {
            LOGGER.info("No VStream GRPC channel was created, nothing to close.");
            return;
        }
        channel.shutdownNow();
        LOGGER.trace("VStream GRPC channel shutdownNow is invoked.");
        if (channel.awaitTermination(5, TimeUnit.SECONDS)) {
            LOGGER.info("VStream GRPC channel is shutdown in time.");
        }
        else {
            LOGGER.warn("VStream GRPC channel is not shutdown in time. Give up waiting.");
        }
    }

    public static Vgtid buildVgtid(String keyspace, List<String> shards, List<String> gtids) {
        Binlogdata.VGtid.Builder builder = Binlogdata.VGtid.newBuilder();
        Vgtid vgtid;
        if (shards == null || shards.isEmpty()) {
            vgtid = Vgtid.of(builder.addShardGtids(
                    Binlogdata.ShardGtid.newBuilder()
                            .setKeyspace(keyspace)
                            .setGtid(Vgtid.CURRENT_GTID)
                            .build())
                    .build());
        }
        else {
            for (int i = 0; i < shards.size(); i++) {
                String shard = shards.get(i);
                String gtid = gtids.get(i);
                builder.addShardGtids(
                        Binlogdata.ShardGtid.newBuilder()
                                .setKeyspace(keyspace)
                                .setShard(shard)
                                .setGtid(gtid)
                                .build());
            }
            vgtid = Vgtid.of(builder.build());
        }
        LOGGER.info("Default VGTID '{}' for keyspace {}, shards: {}, gtids {}", vgtid, keyspace, shards, gtids);
        return vgtid;
    }

    /**
     * Get latest replication position. If offset storage mode is enabled, then read the vgtid that was set
     * by {@link io.debezium.connector.vitess.VitessConnectorTask#getConfigWithOffsets} for the task vgtid
     * property. If not then read it from the configs or get the shards from Vitess to initialize.
     *
     * @param config
     * @return default vgtid
     */
    public static Vgtid defaultVgtid(VitessConnectorConfig config) {
        Vgtid vgtid;
        if (config.offsetStoragePerTask()) {
            List<String> shards = config.getVitessTaskKeyShards();
            vgtid = config.getVitessTaskVgtid();
            LOGGER.info("VGTID is set for the keyspace: {}, shards: {}, vgtid: {}",
                    config.getKeyspace(), shards, vgtid);
        }
        else {
            // If offset storage per task is disabled, then find the vgtid elsewhere
            if (config.getShard() == null || config.getShard().isEmpty()) {
                // This case is not supported by the Vitess, so our workaround is to get all the shards from vtgate.
                if (Vgtid.EMPTY_GTID.equals(config.getVgtid())) {
                    List<String> shards = new VitessMetadata(config).getShards();
                    List<String> gtids = Collections.nCopies(shards.size(), config.getVgtid());
                    vgtid = buildVgtid(config.getKeyspace(), shards, gtids);
                }
                else {
                    // Passing in empty lists will result in "CURRENT" set for all shards
                    vgtid = buildVgtid(config.getKeyspace(), Collections.emptyList(), Collections.emptyList());
                }
                LOGGER.info("Default VGTID '{}' is set to the current gtid of all shards from keyspace: {}",
                        vgtid, config.getKeyspace());
            }
            else {
                // There is a shard specified in the config
                List<String> shards = config.getShard();
                String vgtidString = config.getVgtid();
                List<String> gtids;
                if (Vgtid.CURRENT_GTID.equals(vgtidString) ||
                        Vgtid.EMPTY_GTID.equals(vgtidString)) {
                    gtids = Collections.nCopies(shards.size(), vgtidString);
                    vgtid = buildVgtid(config.getKeyspace(), shards, gtids);
                }
                else {
                    // If it's not current or empty, then it must be an actual vgtid
                    vgtid = Vgtid.of(vgtidString);
                }
                LOGGER.info("VGTID '{}' is set to the GTID {} for keyspace: {} shard: {}",
                        vgtid, vgtidString, config.getKeyspace(), shards);
            }
        }
        return vgtid;
    }

    /**
     * Get latest shard epoch map. If offset storage mode is enabled, then read the epoch that was set
     * by {@link io.debezium.connector.vitess.VitessConnectorTask#getConfigWithOffsets} for the task shard epoch map
     * property. If not then read it from the configs or get the shards from Vitess to initialize.
     *
     * @param config
     * @return
     */
    public static ShardEpochMap defaultShardEpochMap(VitessConnectorConfig config) {
        ShardEpochMap shardEpochMap;
        if (config.offsetStoragePerTask()) {
            // The epoch values are read or initialized to zero in VitessConnectorTask
            shardEpochMap = config.getVitessTaskShardEpochMap();
            LOGGER.info("ShardEpochMap '{}' is set for the keyspace: {}",
                    shardEpochMap, config.getKeyspace());
        }
        else {
            if (!config.getShardEpochMap().isEmpty()) {
                shardEpochMap = ShardEpochMap.of(config.getShardEpochMap());
            }
            else if (config.getShard() == null || config.getShard().isEmpty()) {
                List<String> shards = new VitessMetadata(config).getShards();
                shardEpochMap = ShardEpochMap.init(shards);
            }
            else {
                List<String> shards = config.getShard();
                shardEpochMap = ShardEpochMap.init(shards);
            }
        }
        return shardEpochMap;
    }

    private static Topodata.TabletType toTopodataTabletType(VitessTabletType tabletType) {
        switch (tabletType) {
            case MASTER:
                return Topodata.TabletType.MASTER;
            case REPLICA:
                return Topodata.TabletType.REPLICA;
            case RDONLY:
                return Topodata.TabletType.RDONLY;
            default:
                LOGGER.warn("Unknown tabletType {}", tabletType);
                return null;
        }
    }
}
