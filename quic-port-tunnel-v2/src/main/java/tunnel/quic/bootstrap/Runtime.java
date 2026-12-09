package tunnel.quic.bootstrap;

import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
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
 * 每进程共享的 EventLoop 组、业务线程池和 HashedWheelTimer。R01/R07/R09
 *
 * 客户端每个连接固定在一个 EventLoop 上；连接内的会话、流、MuxPool 状态只在该
 * EventLoop 上修改。服务端默认一个 UDP socket；`ioThreads>1` 时每个 EventLoop
 * 用 SO_REUSEPORT 绑定同端口 socket，连接由内核固定到其中一个。业务线程池只做
 * 建连准备等可能阻塞的工作，有界队列满时拒绝并让调用方在 EventLoop 上清理。
 */
public final class Runtime implements AutoCloseable {
    public final EventLoopGroup group;
    /** 兼容单 EventLoop 调用方的默认线程；业务逻辑应使用自己所属的 EventLoop。 */
    public final EventLoop loop;
    public final ExecutorService business;
    public final Metrics metrics = new Metrics();
    private final HashedWheelTimer timer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);
    private final int ioThreads;

    public Runtime() {
        this(1);
    }

    public Runtime(int ioThreads) {
        if (ioThreads < 1) throw new IllegalArgumentException("ioThreads must be positive");
        this.ioThreads = ioThreads;
        group = new MultiThreadIoEventLoopGroup(ioThreads, NioIoHandler.newFactory());
        loop = group.next();
        business = new ThreadPoolExecutor(Math.max(2, ioThreads), Math.max(2, ioThreads),
                0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128 * Math.max(1, ioThreads)),
                new DefaultThreadFactory("tunnel-business"));
        timer.start();
    }

    /** 轮询取一个 EventLoop，供客户端逐连接分配。R09 */
    public EventLoop nextLoop() {
        return group.next();
    }

    public int ioThreads() {
        return ioThreads;
    }

    /** 到期后投递回默认 EventLoop，任务被取消则丢弃。R07 */
    public Timeout after(long millis, Runnable callback) {
        return after(loop, millis, callback);
    }

    /** 到期后投递回指定 EventLoop，保证期限回调在所有者线程执行。R09 */
    public Timeout after(EventLoop owner, long millis, Runnable callback) {
        return timer.newTimeout(task -> {
            if (task.isCancelled()) return;
            owner.execute(() -> {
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
