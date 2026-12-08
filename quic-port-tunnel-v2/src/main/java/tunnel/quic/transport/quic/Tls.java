package tunnel.quic.transport.quic;

import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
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

/** QUIC TLS 身份与公钥固定。R01 */
public final class Tls {
    private static final String ALIAS = "tunnel";

    private Tls() {
    }

    public static KeyContext server(Path identity) throws IOException, GeneralSecurityException {
        java.security.KeyStore store = load(identity);
        PrivateKey key = (PrivateKey) store.getKey(ALIAS, new char[0]);
        X509Certificate certificate = (X509Certificate) store.getCertificate(ALIAS);
        if (key == null || certificate == null) throw new KeyStoreException("missing tunnel identity");
        QuicSslContext context = QuicSslContextBuilder.forServer(key, null, certificate)
                .earlyData(false)
                .applicationProtocols(Codec.ALPN)
                .build();
        return new KeyContext(context, certificate);
    }

    public static QuicSslContext client(Path publicKeyFile) throws IOException {
        String pem = Files.readString(publicKeyFile).strip();
        String start = "-----BEGIN PUBLIC KEY-----";
        String end = "-----END PUBLIC KEY-----";
        if (!pem.startsWith(start) || !pem.endsWith(end)) throw new IOException("invalid public key PEM");
        byte[] pinned = Base64.getDecoder().decode(
                pem.substring(start.length(), pem.length() - end.length()).replaceAll("\\s", ""));
        return QuicSslContextBuilder.forClient()
                .applicationProtocols(Codec.ALPN)
                .earlyData(false)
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

    public static String publicKeyPem(Path identity) throws IOException, GeneralSecurityException {
        X509Certificate certificate = (X509Certificate) load(identity).getCertificate(ALIAS);
        if (certificate == null) throw new KeyStoreException("missing tunnel identity");
        byte[] der = certificate.getPublicKey().getEncoded();
        return "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(der)
                + "\n-----END PUBLIC KEY-----\n";
    }

    private static java.security.KeyStore load(Path path) throws IOException, GeneralSecurityException {
        java.security.KeyStore store = java.security.KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(path)) {
            store.load(input, new char[0]);
        }
        return store;
    }

    public static final class KeyContext {
        public final QuicSslContext context;
        public final X509Certificate certificate;

        private KeyContext(QuicSslContext context, X509Certificate certificate) {
            this.context = context;
            this.certificate = certificate;
        }
    }
}
