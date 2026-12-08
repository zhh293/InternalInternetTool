package tunnel.quic.core.spi;

import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** 一次操作的过滤器。可以拒绝，或恰好调用一次下游。R01 */
public interface Filter {
    CompletionStage<?> invoke(Invoker.Context context, Supplier<CompletionStage<?>> next);
}
