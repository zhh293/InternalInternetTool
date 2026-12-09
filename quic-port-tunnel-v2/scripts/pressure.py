import concurrent.futures
import hashlib
import json
from process_memory import memory
from pathlib import Path
import re
import socket
import socketserver
import threading
import time

PAYLOAD = bytes(range(256)) * (160 * 1024)
DIGEST = hashlib.sha256(PAYLOAD).digest()
HOST = "127.0.0.1"


def digest_until_fin(sock):
    digest = hashlib.sha256()
    while True:
        part = sock.recv(65536)
        if not part:
            return digest.digest()
        digest.update(part)


def recv_exact(sock, size):
    result = bytearray()
    while len(result) < size:
        data = sock.recv(size - len(result))
        if not data:
            raise EOFError(bytes(result))
        result.extend(data)
    return bytes(result)


class Origin(socketserver.BaseRequestHandler):
    def handle(self):
        sock = self.request
        sock.settimeout(30)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
        sock.sendall(b"ready")
        mode = recv_exact(sock, 1)
        if mode == b"U":
            sock.sendall(b"other-direction")
            if not self.server.resume_upload.wait(20):
                return
            sock.sendall(digest_until_fin(sock))
        elif mode == b"D":
            self.server.download_started.set()
            sock.sendall(PAYLOAD)
            sock.shutdown(socket.SHUT_WR)
        elif mode == b"N":
            sock.sendall(b"ok")


class Fixture(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__((HOST, 0), Origin, bind_and_activate=False)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        self.server_bind()
        self.server_activate()
        self.resume_upload = threading.Event()
        self.download_started = threading.Event()


def metrics(log):
    lines = Path(log).read_text(encoding="utf-8", errors="replace").splitlines()
    line = next((line for line in reversed(lines) if line.startswith("metrics ")), "")
    return {key: int(value) for key, value in re.findall(r"([\w.]+)=(\d+)", line)}


def wait_pressure(near, far, timeout=6):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if near() and far():
            return
        time.sleep(0.05)
    raise AssertionError(f"Pressure did not reach both stages. Near={near()} far={far()}")


def visit(port, operation):
    sock = socket.socket()
    sock.settimeout(30)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
    sock.connect((HOST, port))
    assert recv_exact(sock, 5) == b"ready"
    sock.sendall(operation)
    return sock


def another_flow(port):
    with visit(port, b"N") as other:
        assert recv_exact(other, 2) == b"ok"


def run(fixture, public, server_log, client_log, pids, isolated=True):
    stages = {}

    def snapshot(label):
        stages[label] = {}
        for role, logfile, pid in zip(("server", "client"), (server_log, client_log), pids):
            app = metrics(logfile)
            assert app.get("tcp.peak", 0) <= 16 * 1024 * 1024, app
            stages[label][role] = {"app": app, "process": memory(pid)}

    snapshot("before")
    def paused(log, direction):
        return metrics(log).get("tcp.paused." + direction, 0) > 0

    with concurrent.futures.ThreadPoolExecutor() as io:
        with visit(public, b"U") as upload:
            def send():
                upload.sendall(PAYLOAD)
                upload.shutdown(socket.SHUT_WR)

            future = io.submit(send)
            try:
                assert recv_exact(upload, 15) == b"other-direction"
                wait_pressure(lambda: paused(client_log, "upload2"), lambda: paused(server_log, "upload1"))
                if future.done():
                    future.result()
                if isolated:
                    another_flow(public)
                snapshot("upload_paused")
            finally:
                fixture.resume_upload.set()
            future.result(timeout=30)
            assert recv_exact(upload, 32) == DIGEST
            assert not upload.recv(1)
    print(f"PASS upload backpressure at both stages, reverse traffic, isolated flow and {len(PAYLOAD)} byte digest", flush=True)

    with visit(public, b"D") as download:
        assert fixture.download_started.wait(5)
        wait_pressure(lambda: paused(server_log, "download2"), lambda: paused(client_log, "download1"))
        if isolated:
            another_flow(public)
        snapshot("download_paused")
        assert digest_until_fin(download) == DIGEST
        download.shutdown(socket.SHUT_WR)
    print(f"PASS download backpressure at both stages, isolated flow and {len(PAYLOAD)} byte digest", flush=True)
    end = time.monotonic() + 3
    while time.monotonic() < end:
        if all(metrics(file).get("active.tcp", -1) == 0
               and all(value == 0 for key, value in metrics(file).items() if key.startswith("tcp.bytes."))
               for file in (server_log, client_log)):
            break
        time.sleep(0.05)
    else:
        raise AssertionError("TCP activity and in-flight reservations did not return to baseline")
    snapshot("after")
    output = Path(server_log).parent / "memory.json"
    output.write_text(json.dumps({"payload_bytes_per_direction": len(PAYLOAD), "stages": stages}, indent=2) + "\n",
                      encoding="utf-8")
    print("PASS TCP reservations and active flows returned to zero", flush=True)

