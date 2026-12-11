/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.vitess;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.google.protobuf.ByteString;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.vitess.proto.Query;
import io.vitess.proto.Vtgate;
import io.vitess.proto.Vtrpc;

public class VitessMetadataTest {

    @Test
    public void shouldInsertWorkloadNameInAllQueries() {
        String expectedQuery = "/*vt+ WORKLOAD_NAME=debezium */ Select * keyspace.foo;";
        String actualQuery = VitessMetadata.formatQuery("Select * %s.foo;", "keyspace");
        assertThat(actualQuery).isEqualTo(expectedQuery);
    }

    @Test
    public void shouldGetNonEmptyShards() {
        List<List<String>> rowValues = List.of(
                List.of("zone1", "keyspace", "-80", "PRIMARY", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace", "-80", "REPLICA", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace", "-80", "RDONLY", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace1", "-80", "PRIMARY", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace1", "-80", "REPLICA", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace1", "-80", "RDONLY", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace1", "80-", "PRIMARY", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace1", "80-", "REPLICA", "SERVING", "zone1-001", "d55", "2024-07-11"),
                List.of("zone1", "keyspace1", "80-", "RDONLY", "SERVING", "zone1-001", "d55", "2024-07-11"));
        List<String> shards = VitessMetadata.getNonEmptyShards(rowValues, "keyspace");
        assertThat(shards).isEqualTo(List.of("-80"));
    }

    @Test
    public void shouldParseRow() {
        List<List<String>> expected = List.of(List.of("foo", "bars"));
        List<Query.Row> rows = List.of(
                Query.Row.newBuilder()
                        .addLengths(3)
                        .addLengths(4)
                        .setValues(ByteString.copyFromUtf8("foobars"))
                        .build());
        assertThat(VitessMetadata.parseRows(rows)).isEqualTo(expected);
    }

    @Test
    public void shouldFlattenAndConcat() {
        List<String> expected = List.of("foo", "bar");
        List<List<String>> input = List.of(List.of("foo"), List.of("bar"));
        assertThat(VitessMetadata.flattenAndConcat(input)).isEqualTo(expected);
    }

    @Test
    public void shouldEscapeStringLiteral() {
        assertThat(VitessMetadata.escapeStringLiteral("plain")).isEqualTo("plain");
        assertThat(VitessMetadata.escapeStringLiteral("it's")).isEqualTo("it\\'s");
        assertThat(VitessMetadata.escapeStringLiteral("back\\slash")).isEqualTo("back\\\\slash");
    }

    @Test
    public void shouldEscapeLikePattern() {
        assertThat(VitessMetadata.escapeLikePattern("plain")).isEqualTo("plain");
        assertThat(VitessMetadata.escapeLikePattern("foo_bar")).isEqualTo("foo\\_bar");
        assertThat(VitessMetadata.escapeLikePattern("100%")).isEqualTo("100\\%");
        // Backslash must be escaped first so the backslashes added for `_` / `%` are not themselves doubled.
        assertThat(VitessMetadata.escapeLikePattern("a\\b_c")).isEqualTo("a\\\\b\\_c");
    }

    @Test
    public void shouldFailGetShardsOnErrorResponse() {
        Vtgate.ExecuteResponse response = Vtgate.ExecuteResponse.newBuilder()
                .setError(Vtrpc.RPCError.newBuilder().setCode(Vtrpc.Code.UNAVAILABLE).setMessage("no healthy tablet").build())
                .build();
        assertThatThrownBy(() -> metadataReturning(TestHelper.defaultConfig().build(), response).getShards())
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("no healthy tablet");
        Configuration excludeEmptyShards = TestHelper.defaultConfig().with(VitessConnectorConfig.EXCLUDE_EMPTY_SHARDS, true).build();
        assertThatThrownBy(() -> metadataReturning(excludeEmptyShards, response).getShards())
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("no healthy tablet");
    }

    @Test
    public void shouldFailGetShardsOnResponseWithoutResult() {
        Vtgate.ExecuteResponse response = Vtgate.ExecuteResponse.newBuilder().build();
        assertThatThrownBy(() -> metadataReturning(TestHelper.defaultConfig().build(), response).getShards())
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("no result");
    }

    @Test
    public void shouldFailGetShardsOnUnexpectedShardFormat() {
        Vtgate.ExecuteResponse response = Vtgate.ExecuteResponse.newBuilder()
                .setResult(Query.QueryResult.newBuilder()
                        .addRows(Query.Row.newBuilder().addLengths(4).setValues(ByteString.copyFromUtf8("ks80")).build())
                        .build())
                .build();
        assertThatThrownBy(() -> metadataReturning(TestHelper.defaultConfig().build(), response).getShards())
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("ks80");
    }

    private static VitessMetadata metadataReturning(Configuration config, Vtgate.ExecuteResponse response) {
        return new VitessMetadata(new VitessConnectorConfig(config)) {
            @Override
            protected Vtgate.ExecuteResponse executeQuery(String query, String shard) {
                return response;
            }
        };
    }
}
