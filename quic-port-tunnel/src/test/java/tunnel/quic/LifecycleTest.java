package tunnel.quic;

import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.session.TunnelClient;
import tunnel.quic.server.session.TunnelServer;
import tunnel.quic.transport.quic.Transport;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.concurrent.*;

public final class LifecycleTest {
    private LifecycleTest() {}

    public static void main(String[] args) throws Exception {
        Settings.Server serverSettings = new Settings.Server(Path.of(args[0]));
        Settings.Client clientSettings = new Settings.Client(Path.of(args[1]));
        int published = clientSettings.mappings.get("website").remotePort;
        try (Transport serverTransport = new Transport(); Transport clientTransport = new Transport()) {
            TunnelServer server = new TunnelServer(serverSettings, serverTransport);
            TunnelClient initial = new TunnelClient(clientSettings, clientTransport);
            await(server.start());
            await(initial.start());

            CountDownLatch occupied = new CountDownLatch(2);
            CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < 2; i++) {
                clientTransport.preparation.execute(() -> {
                    occupied.countDown();
                    try { release.await(); }
                    catch (InterruptedException error) { Thread.currentThread().interrupt(); }
                });
            }
            if (!occupied.await(4, TimeUnit.SECONDS)) throw new AssertionError("worker gate failed");
            try (Socket old = open(published)) {
                waitMetric(initial, "opening=1");
                await(initial.stop());
            } finally {
                release.countDown();
            }
            clientTransport.preparation.submit(() -> {}).get(5, TimeUnit.SECONDS);
            waitMetric(initial, "opening=0");

            try (Transport successorTransport = new Transport()) {
                TunnelClient successor = new TunnelClient(clientSettings, successorTransport);
                await(successor.start());
                try (Socket visitor = open(published)) {
                    if (!Arrays.equals(visitor.getInputStream().readNBytes(7), "welcome".getBytes(StandardCharsets.US_ASCII))) {
                        throw new AssertionError("replacement mapping missing");
                    }
                    byte[] payload = "drain this existing flow".getBytes(StandardCharsets.US_ASCII);
                    CompletionStage<Void> stopping = server.stop();
                    visitor.getOutputStream().write(payload);
                    visitor.shutdownOutput();
                    byte[] digest = visitor.getInputStream().readAllBytes();
                    if (!Arrays.equals(digest, MessageDigest.getInstance("SHA-256").digest(payload))) {
                        throw new AssertionError("active stream did not drain before shutdown");
                    }
                    await(stopping);
                    String metrics = server.metrics().get(5, TimeUnit.SECONDS);
                    if (!metrics.contains("bindings=0") || !metrics.contains("active.tcp=0")) {
                        throw new AssertionError(metrics);
                    }
                } finally {
                    await(successor.stop());
                }
            }
        }
        System.out.println("PASS stop during queued OPEN, late worker dispatch, new session ownership, graceful drain and cleanup");
    }

    private static Socket open(int port) throws Exception {
        Socket visitor = new Socket();
        visitor.connect(new InetSocketAddress("127.0.0.1", port), 3000);
        visitor.setSoTimeout(5000);
        return visitor;
    }

    private static void waitMetric(TunnelClient client, String expected) throws Exception {
        for (int i = 0; i < 50; i++) {
            if (client.metrics().get(2, TimeUnit.SECONDS).contains(expected)) return;
            Thread.sleep(20);
        }
        throw new AssertionError("Missing metric " + expected + " in " + client.metrics().get());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}

