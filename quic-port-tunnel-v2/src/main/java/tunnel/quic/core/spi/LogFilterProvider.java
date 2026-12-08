package tunnel.quic.core.spi;

import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** 首版内置的日志过滤器：只记录操作与结果，不记录凭据和载荷。R01 */
public final class LogFilterProvider implements FilterProvider {
    @Override
    public String name() {
        return "log";
    }

    @Override
    public Filter create() {
        return new Filter() {
            @Override
            public CompletionStage<?> invoke(Invoker.Context context, Supplier<CompletionStage<?>> next) {
                long started = System.nanoTime();
                CompletionStage<?> result = next.get();
                result.whenComplete((value, error) -> System.out.println(
                        "spi op=" + context.operation
                                + " endpoint=" + context.endpoint
                                + " client=" + context.clientId
                                + " result=" + (error == null ? "ok" : error.getClass().getSimpleName())
                                + " micros=" + (System.nanoTime() - started) / 1000));
                return result;
            }
        };
    }
}
