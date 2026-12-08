package tunnel.quic.transport.quic;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.quic.*;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.concurrent.Future;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Wire;
import javax.net.ssl.X509TrustManager;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.security.*;
import java.security.cert.*;
import java.util.Base64;
import java.util.concurrent.*;

public final class Transport implements AutoCloseable {
    public static final int CHUNK = 16384;
    public static final int DATAGRAM_QUEUE = 32;
    public static final int STREAM_WINDOW = 128 * 1024;
    public static final int CONNECTION_WINDOW = 4 * 1024 * 1024;
    public static final WriteBufferWaterMark WATERMARK = new WriteBufferWaterMark(CHUNK, 4 * CHUNK);

    public final MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    public final EventLoop loop = group.next();
    public final ExecutorService preparation = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(128));
    private final HashedWheelTimer timer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);

    public Transport() { Quic.ensureAvailability(); }

    public Timeout after(long millis, Runnable callback) {
        return timer.newTimeout(task -> loop.execute(() -> {
            if (!task.isCancelled()) callback.run();
        }), millis, TimeUnit.MILLISECONDS);
    }

    public ChannelFuture listen(Settings.Server cfg, QuicSslContext tls, ChannelHandler peers, ChannelHandler streams) {
        QuicServerCodecBuilder codec = configure(new QuicServerCodecBuilder(), cfg.limits)
                .sslContext(tls).tokenHandler(new RetryTokens())
                .handler(peers).streamHandler(streams);
        return bootstrap(codec.build()).bind(cfg.endpoint);
    }

    public ChannelFuture clientSocket(Settings.Client cfg, QuicSslContext tls) {
        return bootstrap(configure(new QuicClientCodecBuilder(), cfg.limits).sslContext(tls).build()).bind(0);
    }

    public Future<QuicChannel> connect(Channel socket, InetSocketAddress peer, ChannelHandler connection,
                                       ChannelHandler streams) {
        return QuicChannel.newBootstrap(socket).remoteAddress(peer)
                .handler(connection).streamHandler(streams).connect();
    }

    private Bootstrap bootstrap(ChannelHandler handler) {
        return new Bootstrap().group(group).channel(NioDatagramChannel.class).handler(handler);
    }

    private static <B extends QuicCodecBuilder<B>> B configure(B builder, Settings.Limits limits) {
        builder.version(1).maxIdleTimeout(Math.max(15000, limits.deadMillis + 3000L), TimeUnit.MILLISECONDS)
                .initialMaxData(CONNECTION_WINDOW)
                .initialMaxStreamDataBidirectionalLocal(STREAM_WINDOW)
                .initialMaxStreamDataBidirectionalRemote(STREAM_WINDOW)
                .initialMaxStreamsBidirectional(1L + limits.tcp + limits.udp)
                .initialMaxStreamsUnidirectional(0)
                .maxRecvUdpPayloadSize(1350).maxSendUdpPayloadSize(1350);
        if (limits.datagram) builder.datagram(DATAGRAM_QUEUE, DATAGRAM_QUEUE);
        return builder;
    }

    public static void streamOptions(QuicStreamChannel channel, boolean autoRead) {
        channel.config().setReadFrames(false).setAllowHalfClosure(true)
                .setWriteBufferWaterMark(WATERMARK).setRecvByteBufAllocator(new FixedRecvByteBufAllocator(CHUNK).maxMessagesPerRead(1))
                .setAutoRead(autoRead);
    }

    public static KeyStore identity(Path path) throws IOException, GeneralSecurityException {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(path)) {
            store.load(input, new char[0]);
        }
        return store;
    }

    public static QuicSslContext serverTls(Path path) throws IOException, GeneralSecurityException {
        KeyStore store = identity(path);
        PrivateKey key = (PrivateKey) store.getKey("tunnel", new char[0]);
        X509Certificate certificate = (X509Certificate) store.getCertificate("tunnel");
        if (key == null || certificate == null) throw new KeyStoreException("missing tunnel identity");
        return QuicSslContextBuilder.forServer(key, null, certificate)
                .earlyData(false).applicationProtocols(Wire.ALPN).build();
    }

    public static String publicKeyPem(Path path) throws IOException, GeneralSecurityException {
        byte[] der = identity(path).getCertificate("tunnel").getPublicKey().getEncoded();
        return "-----BEGIN PUBLIC KEY-----\n" +
                Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der) +
                "\n-----END PUBLIC KEY-----\n";
    }

    public static QuicSslContext clientTls(Path path) throws IOException {
        String pem = Files.readString(path).strip();
        String start = "-----BEGIN PUBLIC KEY-----";
        String end = "-----END PUBLIC KEY-----";
        if (!pem.startsWith(start) || !pem.endsWith(end)) throw new IOException("invalid public key PEM");
        byte[] pin = Base64.getDecoder().decode(pem.substring(start.length(), pem.length() - end.length())
                .replaceAll("\\s", ""));
        return QuicSslContextBuilder.forClient().applicationProtocols(Wire.ALPN).earlyData(false)
                .endpointIdentificationAlgorithm(null)
                .trustManager(new X509TrustManager() {
                    @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                    @Override public void checkClientTrusted(X509Certificate[] chain, String auth) throws CertificateException {
                        throw new CertificateException("unexpected client validation");
                    }
                    @Override public void checkServerTrusted(X509Certificate[] chain, String auth) throws CertificateException {
                        if (chain.length == 0 || !MessageDigest.isEqual(pin, chain[0].getPublicKey().getEncoded())) {
                            throw new CertificateException("server public key mismatch");
                        }
                        chain[0].checkValidity();
                    }
                }).build();
    }

    @Override public void close() {
        preparation.shutdownNow();
        timer.stop();
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
    }
}

