package tunnel.quic.core.spi;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * 两端共用的责任链。启动时按配置装配一次，连接重建时沿用。R01
 */
public final class Invoker {
    public enum Operation {
        LISTEN,
        CONNECT,
        REGISTER,
        BIND
    }

    public static final class Context {
        public final Operation operation;
        public final String endpoint;
        public final String clientId;
        public final String sessionId;

        public Context(Operation operation, String endpoint, String clientId, String sessionId) {
            this.operation = Objects.requireNonNull(operation);
            this.endpoint = endpoint;
            this.clientId = clientId;
            this.sessionId = sessionId;
        }
    }

    private final List<Filter> filters;

    public Invoker(Map<String, Integer> enabled) {
        this(enabled, ServiceLoader.load(FilterProvider.class));
    }

    public Invoker(Map<String, Integer> enabled, Iterable<FilterProvider> available) {
        Map<String, FilterProvider> providers = new HashMap<>();
        for (FilterProvider provider : available) {
            if (providers.putIfAbsent(provider.name(), provider) != null) {
                throw new IllegalArgumentException("duplicate SPI filter " + provider.name());
            }
        }
        List<String> names = new ArrayList<>(enabled.keySet());
        names.sort(Comparator.<String, Integer>comparing(enabled::get).thenComparing(Comparator.naturalOrder()));
        List<Filter> chain = new ArrayList<>();
        for (String name : names) {
            FilterProvider provider = providers.get(name);
            if (provider == null) throw new IllegalArgumentException("unknown SPI filter " + name);
            chain.add(Objects.requireNonNull(provider.create()));
        }
        filters = List.copyOf(chain);
    }

    @SuppressWarnings("unchecked")
    public <T> CompletionStage<T> invoke(Context context, Supplier<CompletionStage<T>> terminal) {
        return (CompletionStage<T>) proceed(0, context, terminal);
    }

    private CompletionStage<?> proceed(int index, Context context, Supplier<? extends CompletionStage<?>> terminal) {
        try {
            if (index == filters.size()) return Objects.requireNonNull(terminal.get());
            AtomicBoolean called = new AtomicBoolean();
            return Objects.requireNonNull(filters.get(index).invoke(context, () -> {
                if (!called.compareAndSet(false, true)) {
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("filter invoked downstream twice"));
                }
                return proceed(index + 1, context, terminal);
            }));
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(error);
        }
    }
}
