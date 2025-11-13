package example.remotefunctionhttp;

import org.apache.flink.statefun.sdk.java.*;
import org.apache.flink.statefun.sdk.java.message.Message;
import org.apache.flink.statefun.sdk.java.message.MessageBuilder;
import org.apache.flink.statefun.sdk.java.message.MessageWrapper;
import org.apache.flink.statefun.sdk.java.slice.SliceProtobufUtil;
import org.apache.flink.statefun.sdk.reqreply.generated.TypedValue;

import java.util.concurrent.CompletableFuture;

import static example.remotefunctionhttp.GreeterFn2.REMOTE_GREET2;

public class GreeterFn implements StatefulFunction {

    static final TypeName REMOTE_GREET = TypeName.typeNameOf("example", "remote-greet");

    static final ValueSpec<Integer> SEEN = ValueSpec.named("seen3").withIntType();

    @Override
    public CompletableFuture<Void> apply(Context context, Message message) {
//        System.out.println("Remote Greet 1");
        TypedValue typedValue = getTypedValue(message);
//        System.out.println(typedValue.getValue().toStringUtf8());
        String name = typedValue.getValue().toStringUtf8();
        AddressScopedStorage storage = context.storage();
        int seen = storage.get(SEEN).orElse(0);
        storage.set(SEEN, seen + 1);
//        System.out.println(name + " " + seen);
        context.send(
                MessageBuilder.forAddress(REMOTE_GREET2, name)
                        .withValue("Hello " + name + " for the " + seen + "th time from Remote Function")
                        .build());

        return context.done();
    }

    private TypedValue getTypedValue(Message message) {
        if (message instanceof MessageWrapper) {
            return ((MessageWrapper) message).typedValue();
        }
        return TypedValue.newBuilder()
                .setTypenameBytes(ApiExtension.typeNameByteString(message.valueTypeName()))
                .setValue(SliceProtobufUtil.asByteString(message.rawValue()))
                .setHasValue(true)
                .build();
    }

}
