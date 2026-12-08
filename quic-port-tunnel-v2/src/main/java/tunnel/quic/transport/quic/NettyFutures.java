package tunnel.quic.transport.quic;

import io.netty.util.concurrent.Future;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** Netty Future 到 CompletionStage 的适配。R07 */
public final class NettyFutures {
    private NettyFutures() {
    }

    public static <T> CompletableFuture<T> complete(Future<?> future, Supplier<T> value) {
        CompletableFuture<T> result = new CompletableFuture<>();
        future.addListener(done -> {
            if (done.isSuccess()) {
                try {
                    result.complete(value.get());
                } catch (RuntimeException error) {
                    result.completeExceptionally(error);
                }
            } else {
                result.completeExceptionally(done.cause());
            }
        });
        return result;
    }

    public static CompletableFuture<Void> complete(Future<?> future) {
        return complete(future, () -> null);
    }
}
