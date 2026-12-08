package tunnel.quic.bootstrap;

import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.concurrent.DefaultThreadFactory;
import tunnel.quic.core.Metrics;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 每进程共享的 EventLoop、业务线程池和 HashedWheelTimer。R01/R07
 *
 * 首版使用单个 IO EventLoop，因此所有会话、绑定和流状态天然串行；业务线程池只做
 * 建连准备等可能阻塞的工作，有界队列满时拒绝并让调用方在 EventLoop 上清理。
 */
public final class Runtime implements AutoCloseable {
    public final EventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    public final EventLoop loop = group.next();
    public final ExecutorService business = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(128), new DefaultThreadFactory("tunnel-business"));
    public final Metrics metrics = new Metrics();
    private final HashedWheelTimer timer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);

    public Runtime() {
        timer.start();
    }

    /** 到期后投递回 EventLoop，任务被取消则丢弃。R07 */
    public Timeout after(long millis, Runnable callback) {
        return timer.newTimeout(task -> {
            if (task.isCancelled()) return;
            loop.execute(() -> {
                if (!task.isCancelled()) callback.run();
            });
        }, millis, TimeUnit.MILLISECONDS);
    }

    public void execute(Runnable task) {
        loop.execute(task);
    }

    public void submit(Runnable task) {
        try {
            business.execute(task);
        } catch (RejectedExecutionException error) {
            throw error;
        }
    }

    public void cancel(Timeout timeout) {
        if (timeout != null) timeout.cancel();
    }

    @Override
    public void close() {
        business.shutdownNow();
        timer.stop();
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
    }
}
