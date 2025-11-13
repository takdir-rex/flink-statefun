package example.flinkdatastream;

import com.google.protobuf.ByteString;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.statefun.sdk.Context;
import org.apache.flink.statefun.sdk.StatefulFunction;
import org.apache.flink.statefun.sdk.annotations.Persisted;
import org.apache.flink.statefun.sdk.reqreply.generated.TypedValue;
import org.apache.flink.statefun.sdk.state.PersistedValue;

import javax.annotation.Nullable;

import static example.flinkdatastream.DataStreamJob.REMOTE_GREET;

public class GreetFunction implements StatefulFunction {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Persisted
    private final PersistedValue<Integer> seenCount = PersistedValue.of("seen", Integer.class);

    @Override
    public void invoke(Context context, Object input) {
        int seen = seenCount.updateAndGet(GreetFunction::increment);
//        System.out.println("### Send: " + input.toString() + " " + seen);
//        if (seen > 1){
//            try {
//                Thread.sleep(1000000);
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
//        }
//        context.reply(input);
//        context.send(GREETINGS, String.format("Hello %s at the %d-th time", input, seen));
//        System.out.println("Hello " + input.toString());
//        context.send(GREET2, input.toString(), String.format("Hello %s at the %d-th time in Greet", input, seen));
//        context.send(REMOTE_GREET, input.toString(), MessageBuilder.forAddress(REMOTE_FN_TYPENAME, input.toString()).withValue("hello world!").build().asUtf8String());

        context.send(REMOTE_GREET, input.toString(), TypedValue.newBuilder().setHasValue(true).setValue(ByteString.copyFromUtf8(input.toString())).build());
    }

    private static int increment(@Nullable Integer n) {
        return n == null ? 1 : n + 1;
    }
}