package com.cloudforge.worker.grpc;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.slf4j.MDC;

/**
 * Propagates {@code traceId}, {@code deploymentId}, and {@code workerId} on outbound worker gRPC calls.
 */
public class TraceMdcClientInterceptor implements ClientInterceptor {

    public static final Metadata.Key<String> TRACE_ID_HEADER =
            Metadata.Key.of("x-trace-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> DEPLOYMENT_ID_HEADER =
            Metadata.Key.of("x-deployment-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> WORKER_ID_HEADER =
            Metadata.Key.of("x-worker-id", Metadata.ASCII_STRING_MARSHALLER);

    private final String workerId;

    public TraceMdcClientInterceptor(String workerId) {
        this.workerId = workerId;
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method,
            CallOptions callOptions,
            Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
            @Override
            public void start(Listener<RespT> responseListener, Metadata headers) {
                String traceId = MDC.get("traceId");
                String deploymentId = MDC.get("deploymentId");
                if (traceId != null && !traceId.isBlank()) {
                    headers.put(TRACE_ID_HEADER, traceId);
                }
                if (deploymentId != null && !deploymentId.isBlank()) {
                    headers.put(DEPLOYMENT_ID_HEADER, deploymentId);
                }
                if (workerId != null && !workerId.isBlank()) {
                    headers.put(WORKER_ID_HEADER, workerId);
                }
                super.start(responseListener, headers);
            }
        };
    }
}
