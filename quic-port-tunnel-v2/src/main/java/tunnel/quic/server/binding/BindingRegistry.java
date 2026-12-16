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
 * 静态映射注册事务：整批预留、逐项监听、全部成功才提交，失败整批回收。
 * 同一 clientId 的多条连接加入同一个 PortBinding，端口只监听一次。R03/R09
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
        List<PortBinding> created = new ArrayList<>();
        List<PortBinding> joined = new ArrayList<>();
        List<CompletableFuture<Void>> waits = new ArrayList<>();
        synchronized (this) {
            for (MappingSpec mapping : mappings) {
                String key = mapping.protocol + ":" + mapping.remotePort;
                PortBinding existing = reserved.get(key);
                if (existing == null) {
                    PortBinding binding = new PortBinding(this, owner, mapping, bindAddress, runtime, limits);
                    binding.join(owner);
                    reserved.put(key, binding);
                    created.add(binding);
                    waits.add(binding.ready());
                } else if (existing.clientId().equals(owner.clientId())
                        && !existing.closing() && existing.spec().equals(mapping)) {
                    existing.join(owner);
                    joined.add(existing);
                    waits.add(existing.ready());
                } else {
                    rollback(owner, created, joined);
                    return CompletableFuture.failedFuture(new Failure(ErrorCode.CONFLICT, mapping.id));
                }
            }
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        bindNext(owner, created, joined, waits, 0, result);
        return result;
    }

    private void bindNext(ServerSession owner, List<PortBinding> created, List<PortBinding> joined,
                          List<CompletableFuture<Void>> waits, int index, CompletableFuture<Void> result) {
        if (owner.closed() || owner.draining()) {
            rollback(owner, created, joined);
            result.completeExceptionally(new Failure(ErrorCode.BAD_STATE, null));
            return;
        }
        if (index == created.size()) {
            for (PortBinding binding : created) binding.publish();
            CompletableFuture.allOf(waits.toArray(new CompletableFuture[0])).whenComplete((ignored, failure) -> {
                if (failure == null) {
                    result.complete(null);
                } else {
                    rollback(owner, created, joined);
                    Throwable cause = failure instanceof java.util.concurrent.CompletionException
                            ? failure.getCause() : failure;
                    result.completeExceptionally(cause instanceof Failure
                            ? cause : new Failure(ErrorCode.BIND_FAILED, null));
                }
            });
            return;
        }
        PortBinding binding = created.get(index);
        ChannelFuture listen = binding.listen();
        listen.addListener(done -> {
            if (!done.isSuccess() || binding.closing()) {
                binding.close(false);
                rollback(owner, created, joined);
                result.completeExceptionally(new Failure(ErrorCode.BIND_FAILED, binding.spec().id));
            } else {
                bindNext(owner, created, joined, waits, index + 1, result);
            }
        });
    }

    public void remove(ServerSession owner, boolean drain) {
        List<PortBinding> snapshot;
        synchronized (this) {
            snapshot = List.copyOf(reserved.values());
        }
        for (PortBinding binding : snapshot) {
            if (binding.hasMember(owner)) binding.leave(owner, drain);
        }
    }

    void release(PortBinding binding) {
        synchronized (this) {
            reserved.remove(binding.key(), binding);
        }
    }

    /** 面板快照：按 key 排序的已预留/已发布绑定。R10 */
    public synchronized List<PortBinding.Snapshot> snapshot() {
        List<PortBinding.Snapshot> result = new ArrayList<>(reserved.size());
        reserved.values().stream()
                .sorted((left, right) -> left.key().compareTo(right.key()))
                .forEach(binding -> result.add(binding.snapshot()));
        return List.copyOf(result);
    }

    private void rollback(ServerSession owner, List<PortBinding> created, List<PortBinding> joined) {
        for (PortBinding binding : joined) binding.leave(owner, false);
        for (PortBinding binding : created) binding.close(false);
    }
}
