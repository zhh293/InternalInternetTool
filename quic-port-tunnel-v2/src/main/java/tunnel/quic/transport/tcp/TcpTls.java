package tunnel.quic.transport.tcp;

import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import tunnel.quic.protocol.Codec;

import javax.net.ssl.X509TrustManager;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStoreException;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Base64;

/** TCP/TLS 的证书加载与公钥固定；与 QUIC 共用同一份 PKCS12 身份文件。R01 */
final class TcpTls {
    private static final String ALIAS = "tunnel";

    private TcpTls() {
    }

    static SslContext server(Path identity) throws IOException, GeneralSecurityException {
        java.security.KeyStore store = load(identity);
        PrivateKey key = (PrivateKey) store.getKey(ALIAS, new char[0]);
        X509Certificate certificate = (X509Certificate) store.getCertificate(ALIAS);
        if (key == null || certificate == null) throw new KeyStoreException("missing tunnel identity");
        return SslContextBuilder.forServer(key, (String) null, certificate)
                .sslProvider(SslProvider.JDK)
                .applicationProtocolConfig(alpn())
                .build();
    }

    static SslContext client(Path publicKeyFile) throws IOException {
        String pem = Files.readString(publicKeyFile).strip();
        String start = "-----BEGIN PUBLIC KEY-----";
        String end = "-----END PUBLIC KEY-----";
        if (!pem.startsWith(start) || !pem.endsWith(end)) throw new IOException("invalid public key PEM");
        byte[] pinned = Base64.getDecoder().decode(
                pem.substring(start.length(), pem.length() - end.length()).replaceAll("\\s", ""));
        return SslContextBuilder.forClient()
                .sslProvider(SslProvider.JDK)
                .applicationProtocolConfig(alpn())
                .endpointIdentificationAlgorithm(null)
                .trustManager(new X509TrustManager() {
                    @Override
                    public X509Certificate[] getAcceptedIssuers() {
                        return new X509Certificate[0];
                    }

                    @Override
                    public void checkClientTrusted(X509Certificate[] chain, String auth) throws CertificateException {
                        throw new CertificateException("unexpected client validation");
                    }

                    @Override
                    public void checkServerTrusted(X509Certificate[] chain, String auth) throws CertificateException {
                        if (chain.length == 0 || !MessageDigest.isEqual(pinned, chain[0].getPublicKey().getEncoded())) {
                            throw new CertificateException("server public key mismatch");
                        }
                        chain[0].checkValidity();
                    }
                })
                .build();
    }

    private static ApplicationProtocolConfig alpn() {
        return new ApplicationProtocolConfig(
                ApplicationProtocolConfig.Protocol.ALPN,
                ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
                ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
                Codec.TCP_ALPN);
    }

    private static java.security.KeyStore load(Path path) throws IOException, GeneralSecurityException {
        java.security.KeyStore store = java.security.KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(path)) {
            store.load(input, new char[0]);
        }
        return store;
    }
}
