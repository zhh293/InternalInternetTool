package tunnel.quic.transport.quic;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.quic.QuicTokenHandler;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.*;

final class RetryTokens implements QuicTokenHandler {
    private static final int TAG = 32;
    private static final int HEADER = 8 + TAG;
    private final SecretKeySpec key;

    RetryTokens() {
        byte[] secret = new byte[TAG];
        new SecureRandom().nextBytes(secret);
        key = new SecretKeySpec(secret, "HmacSHA256");
    }

    @Override public boolean writeToken(ByteBuf out, ByteBuf dcid, InetSocketAddress address) {
        long issued = System.currentTimeMillis();
        out.writeLong(issued).writeBytes(sign(issued, address, dcid));
        out.writeBytes(dcid, dcid.readerIndex(), dcid.readableBytes());
        return true;
    }

    @Override public int validateToken(ByteBuf token, InetSocketAddress address) {
        int size = token.readableBytes();
        if (size < HEADER + 1 || size > maxTokenLength()) return -1;
        int start = token.readerIndex();
        long timestamp = token.getLong(start);
        long now = System.currentTimeMillis();
        if (timestamp < now - 30000 || timestamp > now) return -1;
        byte[] actual = new byte[TAG];
        token.getBytes(start + 8, actual);
        ByteBuf dcid = token.slice(start + HEADER, size - HEADER);
        return MessageDigest.isEqual(sign(timestamp, address, dcid), actual) ? HEADER : -1;
    }

    @Override public int maxTokenLength() { return HEADER + 20; }

    private byte[] sign(long timestamp, InetSocketAddress address, ByteBuf dcid) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            mac.update(ByteBuffer.allocate(10).putLong(timestamp).putShort((short) address.getPort()).array());
            mac.update(address.getAddress().getAddress());
            for (int i = dcid.readerIndex(); i < dcid.writerIndex(); i++) mac.update(dcid.getByte(i));
            return mac.doFinal();
        } catch (GeneralSecurityException error) {
            throw new IllegalStateException(error);
        }
    }
}

