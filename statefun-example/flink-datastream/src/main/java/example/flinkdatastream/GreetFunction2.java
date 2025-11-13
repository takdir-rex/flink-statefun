package example.flinkdatastream;

import org.apache.flink.statefun.sdk.Context;
import org.apache.flink.statefun.sdk.StatefulFunction;
import org.apache.flink.statefun.sdk.annotations.Persisted;
import org.apache.flink.statefun.sdk.state.PersistedValue;

import javax.annotation.Nullable;

import static example.flinkdatastream.DataStreamJob.GREETINGS;

public class GreetFunction2 implements StatefulFunction {

//    @Persisted
//    private final PersistedValue<Integer> seenCount = PersistedValue.of("seen2", Integer.class);

    @Override
    public void invoke(Context context, Object input) {
//        int seen = seenCount.updateAndGet(GreetFunction2::increment);
//        context.reply(input);
//        System.out.println("$$$ Receive: " + input.toString());
        context.send(GREETINGS, String.format("Output: %s, %d-th time in Greet2", input, 0));
    }

    private static int increment(@Nullable Integer n) {
        return n == null ? 1 : n + 1;
    }
}