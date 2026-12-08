import contextlib
import socket
import struct
import threading
import time

HOST = "127.0.0.1"


class Link:
    def __init__(self, target):
        self.target = (HOST, target)
        self.socket = socket.socket(type=socket.SOCK_DGRAM)
        self.socket.bind((HOST, 0))
        self.socket.settimeout(0.05)
        self.block_to_client = threading.Event()
        self.stopped = threading.Event()
        self.worker = threading.Thread(target=self.forward, daemon=True)
        self.dropped = 0

    @property
    def endpoint(self):
        return self.socket.getsockname()[1]

    def __enter__(self):
        self.worker.start()
        return self

    def __exit__(self, *_):
        self.stopped.set()
        self.worker.join(timeout=2)
        self.socket.close()

    def forward(self):
        visitor = None
        while not self.stopped.is_set():
            try:
                packet, sender = self.socket.recvfrom(65535)
            except TimeoutError:
                continue
            if sender != self.target:
                visitor = sender
                self.socket.sendto(packet, self.target)
            elif visitor is not None:
                if self.block_to_client.is_set():
                    self.dropped += 1
                else:
                    self.socket.sendto(packet, visitor)


def run_udp_pressure(link, public, server_log, wait):
    with contextlib.closing(socket.socket(type=socket.SOCK_DGRAM)) as visitor:
        visitor.settimeout(0.1)
        visitor.sendto(b"ready", (HOST, public))
        visitor.settimeout(3)
        assert visitor.recvfrom(2048)[0] == b"ready"
        visitor.settimeout(0.1)
        link.block_to_client.set()
        try:
            data = bytes(980)
            # Keep the flow active and consume the connection's congestion allowance.
            for seq in range(1200):
                visitor.sendto(struct.pack("!I", seq) + data, (HOST, public))
                if seq % 20 == 19:
                    time.sleep(0.004)
            wait(server_log, "udp.drop.native_full=", timeout=1.0)
            assert link.dropped > 0
        finally:
            link.block_to_client.clear()
        with contextlib.closing(socket.socket(type=socket.SOCK_DGRAM)) as other:
            other.settimeout(0.2)
            end = time.monotonic() + 5
            while time.monotonic() < end:
                other.sendto(b"recovered", (HOST, public))
                try:
                    assert other.recvfrom(4096)[0] == b"recovered"
                    break
                except TimeoutError:
                    continue
            else:
                raise AssertionError("New UDP source did not recover after removal of the block")
    print(f"PASS real QUIC packet blackhole ({link.dropped} drops), native-full accounting and recovery", flush=True)

