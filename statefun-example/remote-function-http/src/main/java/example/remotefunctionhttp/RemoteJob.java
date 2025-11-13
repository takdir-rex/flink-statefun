package example.remotefunctionhttp;

import io.undertow.Undertow;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Headers;
import org.apache.flink.statefun.sdk.java.StatefulFunctionSpec;
import org.apache.flink.statefun.sdk.java.StatefulFunctions;
import org.apache.flink.statefun.sdk.java.handler.RequestReplyHandler;
import org.apache.flink.statefun.sdk.java.slice.Slice;
import org.apache.flink.statefun.sdk.java.slice.Slices;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import static io.undertow.UndertowOptions.ENABLE_HTTP2;

public class RemoteJob {

    public static void main(String[] args) {
        StatefulFunctionSpec spec =
                StatefulFunctionSpec.builder(GreeterFn.REMOTE_GREET)
                        .withValueSpec(GreeterFn.SEEN)
                        .withSupplier(GreeterFn::new)
                        .build();

        StatefulFunctionSpec spec2 =
                StatefulFunctionSpec.builder(GreeterFn2.REMOTE_GREET2)
//                        .withValueSpec(GreeterFn2.SEEN)
                        .withSupplier(GreeterFn2::new)
                        .build();

        // obtain a request-reply handler based on the spec above
        StatefulFunctions functions = new StatefulFunctions();
        functions.withStatefulFunction(spec)
                .withStatefulFunction(spec2);
        RequestReplyHandler handler = functions.requestReplyHandler();

        // this is a generic HTTP server that hands off the request-body
        // to the handler above and visa versa.
        Undertow server =
                Undertow.builder()
                        .addHttpListener(5000, "0.0.0.0")
                        .setHandler(new UndertowHttpHandler(handler))
                        .setServerOption(ENABLE_HTTP2, true)
                        .build();

        server.start();

    }

    private static final class UndertowHttpHandler implements HttpHandler {

        private final RequestReplyHandler handler;

        UndertowHttpHandler(RequestReplyHandler handler) {
            this.handler = Objects.requireNonNull(handler);
        }

        @Override
        public void handleRequest(HttpServerExchange exchange) {
            exchange.getRequestReceiver().receiveFullBytes(this::onRequestBody);
        }

        private void onRequestBody(HttpServerExchange exchange, byte[] requestBytes) {
//            System.out.println("new request --------------");
//            System.out.println(new String(requestBytes));
            exchange.dispatch();
            CompletableFuture<Slice> future = handler.handle(Slices.wrap(requestBytes));
            future.whenComplete((response, exception) -> onComplete(exchange, response, exception));
        }

        private void onComplete(HttpServerExchange exchange, Slice responseBytes, Throwable ex) {
            if (ex != null) {
                ex.printStackTrace(System.out);
                exchange.getResponseHeaders().put(Headers.STATUS, 500);
                exchange.endExchange();
                return;
            }

            System.out.println("XXX " + responseBytes.asReadOnlyByteBuffer().toString());
            exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/octet-stream");
            exchange.getResponseSender().send(responseBytes.asReadOnlyByteBuffer());
        }
    }

}
