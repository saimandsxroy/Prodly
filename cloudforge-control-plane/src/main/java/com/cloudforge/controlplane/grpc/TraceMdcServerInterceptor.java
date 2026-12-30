package com.cloudforge.controlplane.grpc;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Propagates {@code traceId}, {@code deploymentId}, and {@code workerId} from gRPC metadata headers
 * into gRPC {@link Context} and SLF4J {@link MDC}.
 */
@Component
public class TraceMdcServerInterceptor implements ServerInterceptor {

    public static final Metadata.Key<String> TRACE_ID_HEADER =
            Metadata.Key.of("x-trace-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> DEPLOYMENT_ID_HEADER =
            Metadata.Key.of("x-deployment-id", Metadata.ASCII_STRING_MARSHALLER);
    public static final Metadata.Key<String> WORKER_ID_HEADER =
            Metadata.Key.of("x-worker-id", Metadata.ASCII_STRING_MARSHALLER);

    public static final Context.Key<String> TRACE_ID_CTX = Context.key("traceId");
    public static final Context.Key<String> DEPLOYMENT_ID_CTX = Context.key("deploymentId");
    public static final Context.Key<String> WORKER_ID_CTX = Context.key("workerId");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        String traceId = nonBlankOr(headers.get(TRACE_ID_HEADER), UUID.randomUUID().toString());
        String deploymentId = headers.get(DEPLOYMENT_ID_HEADER);
        String workerId = headers.get(WORKER_ID_HEADER);

        Context ctx = Context.current().withValue(TRACE_ID_CTX, traceId);
        if (deploymentId != null && !deploymentId.isBlank()) {
            ctx = ctx.withValue(DEPLOYMENT_ID_CTX, deploymentId);
        }
        if (workerId != null && !workerId.isBlank()) {
            ctx = ctx.withValue(WORKER_ID_CTX, workerId);
        }

        putMdc("traceId", traceId);
        putMdc("deploymentId", deploymentId);
        putMdc("workerId", workerId);
        try {
            return Contexts.interceptCall(ctx, call, headers, next);
        } finally {
            MDC.remove("traceId");
            MDC.remove("deploymentId");
            MDC.remove("workerId");
        }
    }

    private static String nonBlankOr(String candidate, String fallback) {
        return (candidate != null && !candidate.isBlank()) ? candidate : fallback;
    }

    private static void putMdc(String key, String value) {
        if (value != null && !value.isBlank()) {
            MDC.put(key, value);
        }
    }
}
