/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.vitess.connection;

import java.net.SocketAddress;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;

/**
 * Remembers the address of the vtgate that serves a call. When the connector reaches several vtgates
 * through one host name (DNS round robin, a load balancing policy), this tells which one a stream is
 * using, so an error or a stalled stream can be traced back to a vtgate in a bad state.
 */
class VtgateAddressInterceptor implements ClientInterceptor {

    // Log under the connection's category so existing logging configuration keeps working.
    private static final Logger LOGGER = LoggerFactory.getLogger(VitessReplicationConnection.class);

    static final String UNKNOWN_ADDRESS = "unknown";

    private final AtomicReference<SocketAddress> remoteAddress = new AtomicReference<>();

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
            @Override
            public void start(Listener<RespT> responseListener, Metadata headers) {
                super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(responseListener) {
                    @Override
                    public void onHeaders(Metadata headers) {
                        recordRemoteAddress(method);
                        super.onHeaders(headers);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        // A call can fail before any headers, so try again here.
                        recordRemoteAddress(method);
                        super.onClose(status, trailers);
                    }
                }, headers);
            }

            private void recordRemoteAddress(MethodDescriptor<ReqT, RespT> method) {
                // Only valid once the call has headers or is closed.
                SocketAddress address = getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
                if (address != null && remoteAddress.compareAndSet(null, address)) {
                    LOGGER.info("{} is served by vtgate {}", method.getBareMethodName(), address);
                }
            }
        };
    }

    /**
     * @return the address of the vtgate that serves the call, or {@value #UNKNOWN_ADDRESS} if no vtgate has answered yet
     */
    String remoteAddress() {
        SocketAddress address = remoteAddress.get();
        return address != null ? address.toString() : UNKNOWN_ADDRESS;
    }
}
