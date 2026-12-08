package tunnel.quic.transport.quic;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelException;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.util.AttributeKey;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;

/** 本地 UDP 和公网 UDP 监听器共用的小工具。R06 */
public final class UdpSocket {
    private static final AttributeKey<DatagramChannel> SOCKET = AttributeKey.valueOf(UdpSocket.class, "socket");

    private UdpSocket() {
    }

    public static NioDatagramChannel open() {
        try {
            DatagramChannel socket = DatagramChannel.open();
            NioDatagramChannel channel = new NioDatagramChannel(socket);
            channel.attr(SOCKET).set(socket);
            return channel;
        } catch (IOException error) {
            throw new ChannelException(error);
        }
    }

    public static boolean send(Channel channel, ByteBuf payload, InetSocketAddress endpoint) throws IOException {
        ByteBuffer bytes = payload.nioBuffer();
        return channel.attr(SOCKET).get().send(bytes, endpoint) == payload.readableBytes();
    }
}
