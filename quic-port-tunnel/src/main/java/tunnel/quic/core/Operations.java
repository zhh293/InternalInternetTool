package tunnel.quic.core;

import io.netty.util.concurrent.Future;
import tunnel.quic.transport.quic.Transport;
import tunnel.quic.core.spi.Invoker;
import java.util.concurrent.*;
import java.util.function.Supplier;

public final class Operations {
    private Operations() {}

    public static <T> CompletionStage<T> invoke(Transport transport, Invoker invoker,
            Invoker.Context context, Supplier<CompletionStage<T>> terminal) {
        CompletableFuture<T> result = new CompletableFuture<>();
        try {
            transport.preparation.execute(() -> invoker.invoke(context, () -> {
                CompletableFuture<T> channelResult = new CompletableFuture<>();
                transport.loop.execute(() -> {
                    try {
                        terminal.get().whenComplete((value, error) -> complete(channelResult, value, error));
                    } catch (RuntimeException error) {
                        channelResult.completeExceptionally(error);
                    }
                });
                return channelResult;
            }).whenComplete((value, error) -> transport.loop.execute(() -> complete(result, value, error))));
        } catch (RejectedExecutionException error) {
            result.completeExceptionally(error);
        }
        return result;
    }

    public static <T> CompletableFuture<T> netty(Future<?> future, Supplier<T> value) {
        CompletableFuture<T> result = new CompletableFuture<>();
        future.addListener(f -> {
            if (f.isSuccess()) result.complete(value.get());
            else result.completeExceptionally(f.cause());
        });
        return result;
    }

    private static <T> void complete(CompletableFuture<T> result, T value, Throwable error) {
        if (error == null) result.complete(value);
        else result.completeExceptionally(error);
    }
}

