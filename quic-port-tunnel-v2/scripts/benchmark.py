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
from e2e import (ENV, HOST, JAVA, ROOT, TMP, await_log, dual_port, port, process, quic_port, read_size,
                 setup_identity, write_config)

BASELINE = ROOT / "build" / "baseline" / "legacy-tunnel-0.4.1.jar"
BASELINE_SHA256 = "eaada269aeeccad1edd48b25293a2c53d49eadcb905ef2d42a84da944cb71a8a"
DEFAULT_REQUEST_TIMEOUT = 30.0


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


class EchoServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    request_queue_size = 128


def ready_by_echo(remote, deadline=15):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        left = end - time.monotonic()
        try:
            sample(remote, b"ready", timeout=max(0.05, min(2.0, left)))
            return
        except (ConnectionError, TimeoutError, EOFError):
            time.sleep(0.05)
    raise TimeoutError("The benchmark mapping did not pass the readiness probe")


def read_exact(sock, amount, remaining):
    chunks = bytearray()
    while len(chunks) < amount:
        sock.settimeout(remaining())
        segment = sock.recv(amount - len(chunks))
        if not segment:
            raise EOFError(bytes(chunks))
        chunks.extend(segment)
    return bytes(chunks)


def sample(remote, payload, timeout=DEFAULT_REQUEST_TIMEOUT):
    """Run one echo request within a hard deadline, including every recv/send."""
    deadline = time.monotonic() + timeout

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError(f"benchmark request exceeded {timeout:g}s")
        return left

    with socket.create_connection((HOST, remote), timeout=min(2.0, remaining())) as visitor:
        start = time.perf_counter()
        visitor.settimeout(remaining())
        visitor.sendall(struct.pack("!I", len(payload)))
        # Bound application chunks to avoid deadlock with the echo fixture.
        for i in range(0, len(payload), 65536):
            chunk = payload[i:i + 65536]
            visitor.settimeout(remaining())
            visitor.sendall(chunk)
            if read_exact(visitor, len(chunk), remaining) != chunk:
                raise AssertionError("Corrupted benchmark payload")
        elapsed = time.perf_counter() - start
        visitor.shutdown(socket.SHUT_WR)
        return elapsed


def percentile(samples, rank):
    from math import ceil
    return sorted(samples)[max(0, ceil(rank * len(samples)) - 1)]


def aggregate(runs, concurrency, payload, requests):
    samples = [sample for run in runs for sample in run["samples_ms"]]
    successes = sum(run["successes"] for run in runs)
    wall = sum(run["wall_seconds"] for run in runs)
    memory_keys = ("server_memory", "client_memory")
    memory = {}
    for key in memory_keys:
        memory[key] = max((run[key] for run in runs), key=lambda item: item["peak_rss_bytes"])
    return {
        "concurrency": concurrency, "requests": requests * len(runs), "repeats": len(runs),
        "successes": successes,
        "errors": [error for run in runs for error in run["errors"]],
        "timeouts": sum(run.get("timeouts", 0) for run in runs),
        "warmup_errors": [error for run in runs for error in run["warmup_errors"]],
        "payload_bytes_per_direction": len(payload),
        "wall_seconds": wall,
        "bidirectional_megabit_s": 2 * successes * len(payload) * 8 / wall / 1e6 if wall else 0,
        "mean_ms": sum(samples) / len(samples) if samples else None,
        "p95_ms": percentile(samples, .95) if samples else None,
        "p99_ms": percentile(samples, .99) if samples else None,
        "samples_ms": samples,
        "runs": runs,
        "server_memory": memory["server_memory"], "client_memory": memory["client_memory"],
    }


def measure(remote, pids, concurrency, payload, requests, timeout=DEFAULT_REQUEST_TIMEOUT):
    def observation(_):
        try:
            return sample(remote, payload, timeout), None
        except TimeoutError:
            return None, "timeout"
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
        "timeouts": errors.count("timeout"),
        "warmup_errors": [error for _, error in warmup if error is not None],
        "request_timeout_seconds": timeout,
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
    parser.add_argument("--connections", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=DEFAULT_REQUEST_TIMEOUT,
                        help="hard per-request deadline in seconds")
    parser.add_argument("--server-io", type=int, default=0,
                        help="server ioThreads for the new implementation; 0 keeps the config default")
    parser.add_argument("--tcp-chunk", type=int, default=0,
                        help="tcpChunk for the new implementation; 0 keeps the config default")
    parser.add_argument("--skip-legacy", action="store_true")
    args = parser.parse_args()
    if args.requests <= 0 or args.payload_kib <= 0 or min(args.concurrency) <= 0 or args.repeats <= 0:
        parser.error("requests, payload, concurrency and repeats must be positive")
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    if args.server_io < 0 or args.tcp_chunk < 0:
        parser.error("server-io and tcp-chunk must not be negative")
    if min(args.connections) <= 0 or max(args.connections) > 32:
        parser.error("connections must be within 1..32")
    if not args.skip_legacy and hashlib.sha256(BASELINE.read_bytes()).hexdigest() != BASELINE_SHA256:
        raise ValueError("Incorrect legacy baseline jar")

    run = Path(tempfile.mkdtemp(prefix="bench-", dir=TMP))
    print(f"Artifacts: {run}", flush=True)
    setup_identity(run)
    payload = (bytes(range(256)) * 4) * args.payload_kib
    report = {"legacy_sha256": BASELINE_SHA256, "transport": os.environ.get("TUNNEL_TRANSPORT", "quic"),
              "host": platform.platform(),
              "logical_cpus": os.cpu_count(),
              "paths": "same host loopback, no injected delay or loss",
              "scenario": "plain TCP length-prefixed echo, new visitor connection per request",
              "latency": "payload round trip excluding visitor TCP connect",
              "memory": "per-process peak RSS since JVM start, plus current RSS",
              "request_timeout_seconds": args.timeout,
              "connections": args.connections,
              "payload_sha256": hashlib.sha256(payload).hexdigest(), "results": {}}
    variants = [] if args.skip_legacy else ["legacy"]
    variants += [f"quic-{count}" for count in args.connections]
    with EchoServer((HOST, 0), Echo) as origin:
        runner = threading.Thread(target=origin.serve_forever, daemon=True)
        runner.start()
        try:
            for name in variants:
                origin_port = origin.server_address[1]
                remote = dual_port(origin_port)
                write_config(run, quic_port(remote), remote, remote, origin_port, port(socket.SOCK_DGRAM))
                if name == "legacy":
                    legacy_config(run, remote, origin_port)
                    server_cm = legacy_process(run, "server")
                    client_cm = legacy_process(run, "client")
                    server_log = run / "legacy-server.log"
                    server_ready = "Server ready:"
                else:
                    count = int(name.rsplit("-", 1)[1])
                    config = run / "client.yml"
                    yaml = config.read_text(encoding="ascii")
                    start, end = yaml.index("  - id: dns"), yaml.index("limits:")
                    yaml = yaml[:start] + yaml[end:]
                    if count > 1:
                        yaml = yaml.replace("  clientId: office", f"  clientId: office\n  connections: {count}")
                    if args.tcp_chunk:
                        yaml = yaml.replace("limits:\n", f"limits:\n  tcpChunk: {args.tcp_chunk}\n", 1)
                    config.write_text(yaml, encoding="ascii")
                    server_cfg = run / "server.yml"
                    yaml = server_cfg.read_text(encoding="ascii")
                    extra = ""
                    if count > 1:
                        extra += f"  sessionsPerClient: {count}\n"
                    if args.server_io:
                        extra += f"  ioThreads: {args.server_io}\n"
                    if args.tcp_chunk:
                        extra += f"  tcpChunk: {args.tcp_chunk}\n"
                    if extra:
                        yaml = yaml.replace("limits:\n", "limits:\n" + extra, 1)
                    server_cfg.write_text(yaml, encoding="ascii")
                    server_log = run / f"{name}-server.log"
                    server_cm = process("server", server_cfg, server_log, benchmark=True)
                    client_cm = process("client", config, run / f"{name}-client.log", benchmark=True)
                    server_ready = "server=LISTENING"
                with server_cm as server:
                    await_log(server_log, server_ready)
                    with client_cm as client:
                        if name != "legacy":
                            count = int(name.rsplit("-", 1)[1])
                            await_log(run / f"{name}-client.log", "client=office state=READY session=", count=count)
                        ready_by_echo(remote)
                        pids = (server.pid, client.pid)
                        report["results"][name] = []
                        for concurrency in args.concurrency:
                            runs = [measure(remote, pids, concurrency, payload, args.requests, args.timeout)
                                    for _ in range(args.repeats)]
                            result = aggregate(runs, concurrency, payload, args.requests)
                            report["results"][name].append(result)
                            print(name, concurrency, "Mbps", round(result["bidirectional_megabit_s"], 2),
                                  "p95 ms", result["p95_ms"], "errors", len(result["errors"]), flush=True)
        finally:
            origin.shutdown()
            runner.join()
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

