package example.remotefunctionhttp;

import org.apache.flink.statefun.sdk.java.*;
import org.apache.flink.statefun.sdk.java.message.Message;
import org.apache.flink.statefun.sdk.java.message.MessageBuilder;
import org.apache.flink.statefun.sdk.java.message.MessageWrapper;
import org.apache.flink.statefun.sdk.java.slice.SliceProtobufUtil;
import org.apache.flink.statefun.sdk.reqreply.generated.TypedValue;

import java.util.concurrent.CompletableFuture;

public class GreeterFn2 implements StatefulFunction {

    static final TypeName REMOTE_GREET2 = TypeName.typeNameOf("example", "remote-greet2");

    static final TypeName GREET2 = TypeName.typeNameOf("example", "greet2");

//    static final ValueSpec<Integer> SEEN = ValueSpec.named("seen4").withIntType();

    @Override
    public CompletableFuture<Void> apply(Context context, Message message) {
        TypedValue typedValue = getTypedValue(message);
//        System.out.println(typedValue.getValue().toStringUtf8());
        String name = typedValue.getValue().toStringUtf8();
//        AddressScopedStorage storage = context.storage();
//        int seen = 0;
//        storage.set(SEEN, seen + 1);
//        System.out.println(name + " " + seen);
        context.send(
                MessageBuilder.forAddress(GREET2, name)
                        .withValue(name)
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
