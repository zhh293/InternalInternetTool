package tunnel.quic;

import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.AttributeKey;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.session.ClientSession;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.server.binding.BindingRegistry;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.server.session.SessionRegistry;
import tunnel.quic.transport.quic.NettyServer;
import tunnel.quic.transport.quic.Tls;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/** T07 集成：优雅停止排空、新会话重占端口、服务端清理归零。 */
public final class LifecycleTest {
    private static final AttributeKey<ServerSession> SESSION = AttributeKey.valueOf(LifecycleTest.class, "session");

    private LifecycleTest() {
    }

    public static void main(String[] args) throws Exception {
        Settings.Server serverSettings = new Settings.Server(Path.of(args[0]));
        Settings.Client clientSettings = new Settings.Client(Path.of(args[1]));
        int published = clientSettings.mappings.get("website").remotePort();

        try (TestServer server = new TestServer(serverSettings);
             TestClient initial = new TestClient(clientSettings)) {
            await(initial.client.start());
            try (Socket visitor = open(published)) {
                check(Arrays.equals(read(visitor, 7), "welcome".getBytes(StandardCharsets.US_ASCII)));
                CompletionStage<Void> stopping = initial.client.stop();
                byte[] payload = "drain this existing flow".getBytes(StandardCharsets.US_ASCII);
                visitor.getOutputStream().write(payload);
                visitor.getOutputStream().flush();
                visitor.shutdownOutput();
                byte[] digest = readAll(visitor);
                check(Arrays.equals(digest, MessageDigest.getInstance("SHA-256").digest(payload)));
                await(stopping);
            }

            waitClosed(published);

            try (TestClient successor = new TestClient(clientSettings)) {
                await(successor.client.start());
                try (Socket visitor = open(published)) {
                    check(Arrays.equals(read(visitor, 7), "welcome".getBytes(StandardCharsets.US_ASCII)));
                    byte[] payload = "new session owns the port".getBytes(StandardCharsets.US_ASCII);
                    visitor.getOutputStream().write(payload);
                    visitor.getOutputStream().flush();
                    visitor.shutdownOutput();
                    check(Arrays.equals(readAll(visitor), MessageDigest.getInstance("SHA-256").digest(payload)));
                }
                await(successor.client.stop());
            }

            server.close();
            waitMetric(server, "bindings=0");
            waitMetric(server, "active.tcp=0");
        }
        System.out.println("PASS graceful drain, port release, successor session ownership and cleanup");
    }

    private static Socket open(int port) throws Exception {
        Socket visitor = new Socket();
        visitor.connect(new InetSocketAddress("127.0.0.1", port), 3000);
        visitor.setSoTimeout(10000);
        return visitor;
    }

    private static byte[] read(Socket socket, int size) throws Exception {
        byte[] data = socket.getInputStream().readNBytes(size);
        if (data.length != size) throw new AssertionError("short read");
        return data;
    }

    private static byte[] readAll(Socket socket) throws Exception {
        return socket.getInputStream().readAllBytes();
    }

    private static void waitClosed(int port) throws Exception {
        long end = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < end) {
            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress("127.0.0.1", port), 200);
                Thread.sleep(50);
            } catch (Exception closed) {
                return;
            }
        }
        throw new AssertionError("published port was not released");
    }

    private static void waitMetric(TestServer server, String expected) throws Exception {
        for (int i = 0; i < 100; i++) {
            if (server.metrics().contains(expected)) return;
            Thread.sleep(20);
        }
        throw new AssertionError("missing metric " + expected + " in " + server.metrics());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError("lifecycle check failed");
    }

    private static final class TestClient implements AutoCloseable {
        final Runtime runtime;
        final ClientSession client;

        TestClient(Settings.Client config) throws Exception {
            runtime = new Runtime();
            client = new ClientSession(config, runtime);
        }

        @Override
        public void close() {
            runtime.close();
        }
    }

    private static final class TestServer implements AutoCloseable {
        final Runtime runtime;
        final SessionRegistry registry;
        final BindingRegistry bindings;
        final NettyServer netty;
        final Channel listen;

        TestServer(Settings.Server config) throws Exception {
            runtime = new Runtime();
            Tls.KeyContext identity = Tls.server(config.identity);
            registry = new SessionRegistry();
            bindings = new BindingRegistry(config.bindAddress, runtime, config.limits);
            Invoker invoker = new Invoker(config.limits.filters);
            netty = new NettyServer(runtime, identity.context, config.limits);
            listen = netty.listen(config.endpoint,
                    new ChannelInitializer<QuicChannel>() {
                        @Override
                        protected void initChannel(QuicChannel channel) {
                            ServerSession session = new ServerSession(runtime, config, bindings, registry, invoker, channel);
                            channel.attr(SESSION).set(session);
                            session.install();
                        }
                    },
                    new ChannelInitializer<QuicStreamChannel>() {
                        @Override
                        protected void initChannel(QuicStreamChannel stream) {
                            ServerSession session = stream.parent().attr(SESSION).get();
                            if (session == null) stream.shutdown(1).addListener(ignored -> stream.close());
                            else session.onStream(stream);
                        }
                    }).sync().channel();
        }

        String metrics() {
            return runtime.metrics.snapshot();
        }

        private boolean closed;

        @Override
        public synchronized void close() {
            if (closed) return;
            closed = true;
            for (ServerSession session : registry.snapshot()) session.drain();
            long end = System.currentTimeMillis() + 5000;
            try {
                while (registry.size() > 0 && System.currentTimeMillis() < end) Thread.sleep(20);
                listen.close().sync();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            runtime.close();
        }
    }
}
