package tunnel.quic.core;

import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Wire;

public final class BudgetTest {
    private BudgetTest() {}

    public static void run() {
        Metrics metrics = new Metrics();
        Session session = new Session(null, null, metrics) {
            @Override protected void controlFrame(Wire.Frame ignored) {}
            @Override protected void onClose(String reason) {}
        };
        Flow visitor = new Flow(session, new Settings.Mapping("udp", "udp", 1053, null), true);
        int bytes = 1000;
        for (int i = 0; i < 8; i++) check(session.reserveDatagram(visitor, bytes));
        check(!session.reserveDatagram(visitor, bytes));
        Flow other = new Flow(session, visitor.mapping, true);
        check(session.reserveDatagram(other, bytes));
        session.releaseDatagram(other, bytes);
        for (int i = 0; i < 8; i++) session.releaseDatagram(visitor, bytes);
        check(visitor.udpBytes == 0 && visitor.udpPackets == 0 && other.udpPackets == 0);
        check(session.reserveDatagram(visitor, bytes));
        session.releaseDatagram(visitor, bytes);

        check(session.reserveTcp("upload1", Session.TCP_BUDGET));
        check(!session.reserveTcp("download2", 1));
        session.releaseTcp("upload1", Session.TCP_BUDGET);
        check(session.reserveTcp("download2", Session.TCP_BUDGET));
        session.releaseTcp("download2", Session.TCP_BUDGET);
        System.out.println("PASS TCP session aggregate cap and UDP per-association budget isolation");
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError();
    }
}

