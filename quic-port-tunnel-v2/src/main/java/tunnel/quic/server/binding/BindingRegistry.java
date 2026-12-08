package tunnel.quic.server.binding;

import io.netty.channel.ChannelFuture;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.server.session.ServerSession;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * 静态映射注册事务：整批预留、逐项监听、全部成功才提交，失败整批回收。R03
 */
public final class BindingRegistry {
    private final InetAddress bindAddress;
    private final Runtime runtime;
    private final Settings.Limits limits;
    private final Map<String, PortBinding> reserved = new HashMap<>();

    public BindingRegistry(InetAddress bindAddress, Runtime runtime, Settings.Limits limits) {
        this.bindAddress = bindAddress;
        this.runtime = runtime;
        this.limits = limits;
    }

    public static final class Failure extends RuntimeException {
        public final ErrorCode error;
        public final String mapping;

        public Failure(ErrorCode error, String mapping) {
            super(error.name());
            this.error = error;
            this.mapping = mapping;
        }
    }

    public CompletableFuture<Void> bind(ServerSession owner, List<MappingSpec> mappings) {
        List<PortBinding> batch = new ArrayList<>();
        for (MappingSpec mapping : mappings) {
            PortBinding binding = new PortBinding(this, owner, mapping, bindAddress, runtime, limits);
            if (reserved.putIfAbsent(binding.key(), binding) != null) {
                for (PortBinding created : batch) created.close(false);
                return CompletableFuture.failedFuture(new Failure(ErrorCode.CONFLICT, mapping.id));
            }
            batch.add(binding);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        bindNext(owner, batch, 0, result);
        return result;
    }

    private void bindNext(ServerSession owner, List<PortBinding> batch, int index, CompletableFuture<Void> result) {
        if (owner.closed() || owner.draining()) {
            for (PortBinding binding : batch) binding.close(false);
            result.completeExceptionally(new Failure(ErrorCode.BAD_STATE, null));
            return;
        }
        if (index == batch.size()) {
            for (PortBinding binding : batch) binding.publish();
            result.complete(null);
            return;
        }
        PortBinding binding = batch.get(index);
        ChannelFuture listen = binding.listen();
        listen.addListener(done -> {
            if (!done.isSuccess() || binding.closing()) {
                for (PortBinding created : batch) created.close(false);
                result.completeExceptionally(new Failure(ErrorCode.BIND_FAILED, binding.spec().id));
            } else {
                bindNext(owner, batch, index + 1, result);
            }
        });
    }

    public void remove(ServerSession owner, boolean drain) {
        for (PortBinding binding : List.copyOf(reserved.values())) {
            if (binding.owner() == owner) binding.close(drain);
        }
    }

    void release(PortBinding binding) {
        reserved.remove(binding.key(), binding);
    }
}
