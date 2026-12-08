package tunnel.quic.core.spi;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

public final class Invoker {
    public enum Operation { LISTEN, CONNECT, REGISTER, BIND }

    public static final class Context {
        public final Operation operation;
        public final String endpoint, clientId, sessionId;

        public Context(Operation operation, String endpoint, String clientId, String sessionId) {
            this.operation = Objects.requireNonNull(operation);
            this.endpoint = endpoint;
            this.clientId = clientId;
            this.sessionId = sessionId;
        }
    }

    public interface Filter {
        CompletionStage<?> invoke(Context context, Supplier<CompletionStage<?>> next);
    }

    public interface FilterProvider {
        String name();
        Filter create();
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

    private CompletionStage<?> proceed(int index, Context context, Supplier<? extends CompletionStage<?>> next) {
        try {
            if (index == filters.size()) return Objects.requireNonNull(next.get());
            AtomicBoolean called = new AtomicBoolean();
            return Objects.requireNonNull(filters.get(index).invoke(context, () -> {
                if (!called.compareAndSet(false, true)) {
                    return CompletableFuture.failedFuture(new IllegalStateException("filter invoked downstream twice"));
                }
                return proceed(index + 1, context, next);
            }));
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }
}

