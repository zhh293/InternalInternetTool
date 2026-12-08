package tunnel.quic.bootstrap;

import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufAllocatorMetricProvider;
import tunnel.quic.client.session.TunnelClient;
import tunnel.quic.server.session.TunnelServer;
import tunnel.quic.transport.quic.Transport;
import java.nio.file.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 3 && args[0].equals("public-key")) {
            Files.writeString(Path.of(args[2]), Transport.publicKeyPem(Path.of(args[1])),
                    StandardOpenOption.CREATE_NEW);
            return;
        }
        if (args.length != 2 || !(args[0].equals("server") || args[0].equals("client"))) {
            throw new IllegalArgumentException("Usage: server|client config.yml or public-key identity.p12 public.pem");
        }
        try (Transport transport = new Transport()) {
            if (args[0].equals("server")) {
                TunnelServer server = new TunnelServer(new Settings.Server(Path.of(args[1])), transport);
                server.start().toCompletableFuture().get(15, TimeUnit.SECONDS);
                System.out.println("server=LISTENING");
                run(server::stop, server::metrics);
            } else {
                TunnelClient client = new TunnelClient(new Settings.Client(Path.of(args[1])), transport);
                client.start();
                run(client::stop, client::metrics);
            }
        }
    }

    private static String memory() {
        Runtime jvm = Runtime.getRuntime();
        long heapUsed = jvm.totalMemory() - jvm.freeMemory();
        String snapshot = " memory.heap.used=" + heapUsed;
        ByteBufAllocator allocator = ByteBufAllocator.DEFAULT;
        if (allocator instanceof ByteBufAllocatorMetricProvider) {
            long direct = ((ByteBufAllocatorMetricProvider) allocator).metric().usedDirectMemory();
            snapshot += " memory.netty.direct=" + direct;
        }
        return snapshot;
    }

    private static void run(Supplier<CompletionStage<Void>> stop, Supplier<CompletableFuture<String>> metrics)
            throws InterruptedException {
        CountDownLatch stopped = new CountDownLatch(1);
        Thread hook = new Thread(() -> {
            try {
                stop.get().toCompletableFuture().get();
                System.out.println("metrics " + metrics.get().get() + memory());
            } catch (ExecutionException | InterruptedException error) {
                System.err.println("stop=" + error.getClass().getSimpleName());
            } finally { stopped.countDown(); }
        }, "tunnel-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        long interval = Long.getLong("tunnel.metrics.ms", 5000);
        while (!stopped.await(interval, TimeUnit.MILLISECONDS)) {
            try { System.out.println("metrics " + metrics.get().get(1, TimeUnit.SECONDS) + memory()); }
            catch (ExecutionException | TimeoutException error) {
                System.err.println("metrics=" + error.getClass().getSimpleName());
            }
        }
    }
}

