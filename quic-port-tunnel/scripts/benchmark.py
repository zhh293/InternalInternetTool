"""Matched localhost comparison for the legacy release and the QUIC implementation."""
import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import platform
import socket
import socketserver
import struct
import tempfile
import threading
import time

from process_memory import memory
from e2e import ENV, HOST, JAVA, ROOT, TMP, await_log, port, process, read_size, setup_identity, write_config

BASELINE = ROOT / "build" / "baseline" / "legacy-tunnel-0.4.1.jar"
BASELINE_SHA256 = "eaada269aeeccad1edd48b25293a2c53d49eadcb905ef2d42a84da944cb71a8a"


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        length = struct.unpack("!I", read_size(self.request, 4))[0]
        while length:
            data = self.request.recv(min(length, 65536))
            if not data:
                return
            self.request.sendall(data)
            length -= len(data)
        self.request.settimeout(3)
        try:
            self.request.recv(1)
        except (TimeoutError, ConnectionError):
            pass


def ready_by_echo(remote, deadline=15):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        try:
            sample(remote, b"ready")
            return
        except (ConnectionError, TimeoutError, EOFError):
            time.sleep(0.05)
    raise TimeoutError("The benchmark mapping did not pass the readiness probe")


def sample(remote, payload):
    with socket.create_connection((HOST, remote), timeout=2) as visitor:
        visitor.settimeout(15)
        start = time.perf_counter()
        visitor.sendall(struct.pack("!I", len(payload)))
        # Bound application chunks to avoid deadlock with the echo fixture.
        for i in range(0, len(payload), 65536):
            chunk = payload[i:i + 65536]
            visitor.sendall(chunk)
            if read_size(visitor, len(chunk)) != chunk:
                raise AssertionError("Corrupted benchmark payload")
        elapsed = time.perf_counter() - start
        visitor.shutdown(socket.SHUT_WR)
        return elapsed


def percentile(samples, rank):
    from math import ceil
    return sorted(samples)[max(0, ceil(rank * len(samples)) - 1)]


def measure(remote, pids, concurrency, payload, requests):
    def observation(_):
        try:
            return sample(remote, payload), None
        except (OSError, EOFError, AssertionError) as error:
            return None, type(error).__name__

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        warmup = list(pool.map(observation, range(concurrency)))
        started = time.perf_counter()
        outcomes = list(pool.map(observation, range(requests)))
        wall = time.perf_counter() - started
    times = [duration for duration, error in outcomes if error is None]
    errors = [error for _, error in outcomes if error is not None]
    return {
        "concurrency": concurrency, "requests": requests, "successes": len(times), "errors": errors,
        "warmup_errors": [error for _, error in warmup if error is not None],
        "payload_bytes_per_direction": len(payload),
        "wall_seconds": wall, "bidirectional_megabit_s": 2 * len(times) * len(payload) * 8 / wall / 1e6,
        "mean_ms": 1000 * sum(times) / len(times) if times else None,
        "p95_ms": 1000 * percentile(times, .95) if times else None,
        "p99_ms": 1000 * percentile(times, .99) if times else None,
        "samples_ms": [1000 * seconds for seconds in times],
        "server_memory": memory(pids[0]), "client_memory": memory(pids[1]),
    }


def legacy_config(run, remote, origin):
    ports = set()
    while len(ports) < 3:
        ports.add(port(socket.SOCK_STREAM))
    control, work, mgmt = sorted(ports)
    server = f"""bindHost={HOST}
controlPort={control}
workPort={work}
publicBindHost={HOST}
allowedPortStart={remote}
allowedPortEnd={remote}
tokenFile=auth.token
certFile=cert.pem
keyFile=key.pem
managementPort={mgmt}
managementBindHost={HOST}
"""
    client = f"""serverHost={HOST}
controlPort={control}
workPort={work}
clientId=office
tokenFile=auth.token
caFile=cert.pem
map.website={remote},{HOST},{origin}
"""
    (run / "server.properties").write_text(server, encoding="ascii")
    (run / "client.properties").write_text(client, encoding="ascii")


def legacy_process(run, role):
    import contextlib
    import subprocess

    @contextlib.contextmanager
    def launch():
        with (run / f"legacy-{role}.log").open("wb") as out:
            proc = subprocess.Popen(JAVA[:4] + ["-jar", str(BASELINE), role, "-c", f"{role}.properties"],
                                    cwd=run, env=ENV, stdout=out, stderr=subprocess.STDOUT)
            try:
                yield proc
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(10)
    return launch()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--payload-kib", type=int, default=128)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 4, 16])
    args = parser.parse_args()
    if args.requests <= 0 or args.payload_kib <= 0 or min(args.concurrency) <= 0:
        parser.error("requests, payload and concurrency must be positive")
    if hashlib.sha256(BASELINE.read_bytes()).hexdigest() != BASELINE_SHA256:
        raise ValueError("Incorrect legacy baseline jar")

    run = Path(tempfile.mkdtemp(prefix="bench-", dir=TMP))
    print(f"Artifacts: {run}", flush=True)
    setup_identity(run)
    payload = (bytes(range(256)) * 4) * args.payload_kib
    report = {"legacy_sha256": BASELINE_SHA256, "host": platform.platform(),
              "paths": "same host loopback, no injected delay or loss",
              "scenario": "plain TCP length-prefixed echo, new visitor connection per request",
              "latency": "payload round trip excluding visitor TCP connect",
              "memory": "per-process peak RSS since JVM start, plus current RSS",
              "payload_sha256": hashlib.sha256(payload).hexdigest(), "results": {}}
    with socketserver.ThreadingTCPServer((HOST, 0), Echo) as origin:
        origin.daemon_threads = True
        runner = threading.Thread(target=origin.serve_forever, daemon=True)
        runner.start()
        try:
            for name in ("legacy", "quic"):
                remote = port(socket.SOCK_STREAM)
                origin_port = origin.server_address[1]
                write_config(run, port(socket.SOCK_DGRAM), remote, remote, origin_port, port(socket.SOCK_DGRAM))
                if name == "legacy":
                    legacy_config(run, remote, origin_port)
                    server_cm = legacy_process(run, "server")
                    client_cm = legacy_process(run, "client")
                    server_log = run / "legacy-server.log"
                    server_ready = "Server ready:"
                else:
                    config = run / "client.yml"
                    yaml = config.read_text(encoding="ascii")
                    start, end = yaml.index("  - id: dns"), yaml.index("limits:")
                    config.write_text(yaml[:start] + yaml[end:], encoding="ascii")
                    server_log = run / "quic-server.log"
                    server_cm = process("server", run / "server.yml", server_log, benchmark=True)
                    client_cm = process("client", config, run / "quic-client.log", benchmark=True)
                    server_ready = "server=LISTENING"
                with server_cm as server:
                    await_log(server_log, server_ready)
                    with client_cm as client:
                        ready_by_echo(remote)
                        pids = (server.pid, client.pid)
                        report["results"][name] = []
                        for concurrency in args.concurrency:
                            result = measure(remote, pids, concurrency, payload, args.requests)
                            report["results"][name].append(result)
                            print(name, concurrency, "Mbps", round(result["bidirectional_megabit_s"], 2),
                                  "p95 ms", result["p95_ms"], "errors", len(result["errors"]), flush=True)
        finally:
            origin.shutdown()
            runner.join()
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

