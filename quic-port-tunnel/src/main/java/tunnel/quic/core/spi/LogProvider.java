package tunnel.quic.core.spi;

public final class LogProvider implements Invoker.FilterProvider {
    @Override public String name() { return "log"; }

    @Override
    public Invoker.Filter create() {
        return (context, next) -> next.get().whenComplete((value, failure) ->
                System.out.println("operation=" + context.operation + " endpoint=" + context.endpoint + " result=" + (failure == null ? "ok" : "error")));
    }
}

