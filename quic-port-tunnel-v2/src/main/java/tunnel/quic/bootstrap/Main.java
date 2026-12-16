package tunnel.quic.bootstrap;

import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufAllocatorMetricProvider;
import io.netty.channel.ChannelFuture;
import tunnel.quic.client.session.ClientPool;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.launcher.LauncherConfig;
import tunnel.quic.launcher.LauncherServer;
import tunnel.quic.launcher.LauncherService;
import tunnel.quic.panel.ClientPanelSource;
import tunnel.quic.panel.PanelServer;
import tunnel.quic.panel.ServerPanelSource;
import tunnel.quic.server.binding.BindingRegistry;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.server.session.SessionRegistry;
import tunnel.quic.transport.TunnelServer;
import tunnel.quic.transport.TunnelTransports;
import tunnel.quic.transport.quic.Tls;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** 启动入口：读取配置、装配 SPI/EventLoop/业务池/时间轮。R01 */
public final class Main {
    private Main() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 3 && args[0].equals("public-key")) {
            Files.writeString(Path.of(args[2]), Tls.publicKeyPem(Path.of(args[1])),
                    StandardOpenOption.CREATE_NEW);
            return;
        }
        if (args.length >= 1 && (args[0].equals("launcher") || args[0].equals("launcher-server")
                || args[0].equals("ops")) && args.length <= 2) {
            if (args[0].equals("ops")) {
                runOps(args.length == 2 ? Path.of(args[1]) : null);
            } else {
                LauncherConfig.Role role = args[0].equals("launcher")
                        ? LauncherConfig.Role.CLIENT : LauncherConfig.Role.SERVER;
                runLauncher(args.length == 2 ? Path.of(args[1]) : null, role);
            }
            return;
        }
        if (args.length != 2 || !(args[0].equals("server") || args[0].equals("client"))) {
            throw new IllegalArgumentException(
                    "Usage: server|client config.yml, launcher [launcher.yml], launcher-server [launcher.yml], "
                            + "ops [ops.yml], or public-key identity.p12 public.pem");
        }
        long startedAt = System.currentTimeMillis();
        if (args[0].equals("server")) {
            Settings.Server config = new Settings.Server(Path.of(args[1]));
            try (Runtime runtime = new Runtime(config.ioThreads())) {
                runServer(config, runtime, startedAt);
            }
        } else {
            Settings.Client config = new Settings.Client(Path.of(args[1]));
            try (Runtime runtime = new Runtime(config.ioThreads())) {
                runClient(config, runtime, startedAt);
            }
        }
    }

    private static void runServer(Settings.Server config, Runtime runtime, long startedAt) throws Exception {
        SessionRegistry registry = new SessionRegistry(config.limits.sessionsPerClient);
        BindingRegistry bindings = new BindingRegistry(config.bindAddress, runtime, config.limits);
        PanelServer panel = config.panel == null ? null : PanelServer.start(config.panel,
                new ServerPanelSource(config, registry, bindings, runtime, startedAt));
        try (PanelServer lease = panel) {
            Invoker invoker = new Invoker(config.limits.filters);
            TunnelServer transport = TunnelTransports.server(config, runtime);
            CompletableFuture<ChannelFuture> started = new CompletableFuture<>();
            runtime.submit(() -> invoker.invoke(
                    new Invoker.Context(Invoker.Operation.LISTEN, config.endpoint.toString(), null, null),
                    () -> {
                        ChannelFuture future = transport.listen(config.endpoint, connection -> {
                            if (registry.size() >= config.limits.maxClients) {
                                connection.close();
                                return;
                            }
                            ServerSession session = new ServerSession(runtime, config, bindings, registry,
                                    invoker, connection);
                            connection.streamHandler(session::onStream);
                            connection.datagramHandler(session::onDatagram);
                            connection.closeHandler(cause -> session.close(
                                    cause == null ? "transport_closed" : "transport_error"));
                        });
                        return tunnel.quic.transport.quic.NettyFutures.complete(future, () -> future);
                    }
            ).whenComplete((future, error) -> {
                if (error != null) started.completeExceptionally(error);
                else started.complete(future);
            }));
            ChannelFuture listen = started.get(15, TimeUnit.SECONDS);
            listen.sync();
            System.out.println("server=LISTENING");

            CountDownLatch stopped = new CountDownLatch(1);
            java.lang.Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    for (ServerSession session : registry.snapshot()) session.drain();
                    long end = System.currentTimeMillis() + config.limits.drainMillis + 1000L;
                    while (registry.size() > 0 && System.currentTimeMillis() < end) Thread.sleep(20);
                    transport.close();
                    System.out.println("metrics " + runtime.metrics.snapshot() + memory());
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                } finally {
                    stopped.countDown();
                }
            }, "tunnel-shutdown"));
            metricsLoop(runtime, stopped);
        }
    }

    private static void runClient(Settings.Client config, Runtime runtime, long startedAt) throws Exception {
        ClientPool client = new ClientPool(config, runtime);
        PanelServer panel = config.panel == null ? null : PanelServer.start(config.panel,
                new ClientPanelSource(config, client, runtime, startedAt));
        try (PanelServer lease = panel) {
            CompletionStage<Void> ready = client.start();
            CountDownLatch stopped = new CountDownLatch(1);
            java.lang.Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    client.stop().toCompletableFuture().get(config.limits.drainMillis + 2000L,
                            TimeUnit.MILLISECONDS);
                    System.out.println("metrics " + client.snapshotMetrics().get(1, TimeUnit.SECONDS) + memory());
                } catch (ExecutionException | TimeoutException error) {
                    System.err.println("stop=" + error.getClass().getSimpleName());
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                } finally {
                    stopped.countDown();
                }
            }, "tunnel-shutdown"));
            ready.whenComplete((ignored, error) -> {
                if (error != null) System.err.println("client start failed: " + error.getMessage());
            });
            metricsLoop(runtime, stopped);
        }
    }

    private static void runLauncher(Path configFile, LauncherConfig.Role role) throws Exception {
        LauncherConfig config = LauncherConfig.load(configFile, role);
        try (LauncherService service = new LauncherService(config.workDir, role);
             LauncherServer server = LauncherServer.start(config, service)) {
            CountDownLatch stopped = new CountDownLatch(1);
            java.lang.Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    service.close();
                } finally {
                    stopped.countDown();
                }
            }, "launcher-shutdown"));
            stopped.await();
        }
    }

    private static void runOps(Path configFile) throws Exception {
        LauncherConfig config = LauncherConfig.load(configFile, LauncherConfig.Role.OPS);
        try (tunnel.quic.launcher.OpsService service = new tunnel.quic.launcher.OpsService(config.workDir);
             LauncherServer server = LauncherServer.start(config, service)) {
            CountDownLatch stopped = new CountDownLatch(1);
            java.lang.Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    service.close();
                } finally {
                    stopped.countDown();
                }
            }, "ops-launcher-shutdown"));
            stopped.await();
        }
    }

    private static void metricsLoop(Runtime runtime, CountDownLatch stopped) throws InterruptedException {
        long interval = Long.getLong("tunnel.metrics.ms", 5000);
        while (!stopped.await(interval, TimeUnit.MILLISECONDS)) {
            System.out.println("metrics " + runtime.metrics.snapshot() + memory());
        }
    }

    private static String memory() {
        java.lang.Runtime jvm = java.lang.Runtime.getRuntime();
        long heapUsed = jvm.totalMemory() - jvm.freeMemory();
        String snapshot = " memory.heap.used=" + heapUsed;
        ByteBufAllocator allocator = ByteBufAllocator.DEFAULT;
        if (allocator instanceof ByteBufAllocatorMetricProvider) {
            long direct = ((ByteBufAllocatorMetricProvider) allocator).metric().usedDirectMemory();
            snapshot += " memory.netty.direct=" + direct;
        }
        return snapshot;
    }
}
