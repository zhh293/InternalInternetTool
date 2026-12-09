"""Remote Linux CPU attribution for the legacy and QUIC data paths.

Run on the same host as the benchmark (the remote acceptance VM). It starts each
variant separately, measures 128 KiB echo throughput, and samples /proc for
process/thread CPU time. QUIC path stats are enabled through JAVA_TOOL_OPTIONS.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import re
import secrets
import tempfile
import time

import benchmark
import e2e
from benchmark import Echo, EchoServer, legacy_config, legacy_process, ready_by_echo
from e2e import HOST, TMP, await_log, dual_port, process, quic_port, setup_identity, write_config

CLK = os.sysconf("SC_CLK_TCK")


def cpu_ticks(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().split()
        return int(fields[13]) + int(fields[14])
    except (FileNotFoundError, ProcessLookupError, IndexError, ValueError):
        return None


def thread_ticks(pid):
    result = {}
    try:
        tasks = Path(f"/proc/{pid}/task").iterdir()
        for task in tasks:
            try:
                fields = (task / "stat").read_text().split()
                result[int(fields[0])] = int(fields[13]) + int(fields[14])
            except (FileNotFoundError, ProcessLookupError, IndexError, ValueError):
                pass
    except (FileNotFoundError, ProcessLookupError):
        pass
    return result


class CpuWindow:
    def __init__(self, pids):
        self.pids = pids
        self.started = 0.0
        self.base = {}

    def begin(self):
        self.started = time.perf_counter()
        self.base = {pid: (cpu_ticks(pid), thread_ticks(pid)) for pid in self.pids}

    def end(self):
        elapsed = time.perf_counter() - self.started
        result = {}
        for pid in self.pids:
            total, threads = cpu_ticks(pid), thread_ticks(pid)
            base_total, base_threads = self.base[pid]
            if total is None or base_total is None:
                continue
            deltas = {tid: ticks - base_threads.get(tid, 0) for tid, ticks in threads.items()}
            top = max(deltas.values(), default=0)
            result[str(pid)] = {
                "cpu_cores": round((total - base_total) / CLK / elapsed, 3),
                "top_thread_cores": round(top / CLK / elapsed, 3),
                "threads": len(threads),
                "elapsed_ms": round(elapsed * 1000),
            }
        return result


def observed(remote, payload, timeout):
    try:
        return benchmark.sample(remote, payload, timeout), None
    except TimeoutError:
        return None, "timeout"
    except (OSError, EOFError, AssertionError) as error:
        return None, type(error).__name__


def measure(remote, pids, concurrency, payload, requests, warmup_requests=0,
            timeout=benchmark.DEFAULT_REQUEST_TIMEOUT):
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        warmup = list(pool.map(lambda _: observed(remote, payload, timeout), range(concurrency)))
        warmup += list(pool.map(lambda _: observed(remote, payload, timeout), range(warmup_requests)))
        monitor = CpuWindow(pids)
        monitor.begin()
        started = time.perf_counter()
        outcomes = list(pool.map(lambda _: observed(remote, payload, timeout), range(requests)))
        wall = time.perf_counter() - started
        cpu = monitor.end()
    times = [duration for duration, error in outcomes if error is None]
    errors = [error for _, error in outcomes if error is not None]
    return {
        "concurrency": concurrency,
        "successes": len(times),
        "requests": requests,
        "wall_seconds": wall,
        "bidirectional_megabit_s": 2 * len(times) * len(payload) * 8 / wall / 1e6 if wall else 0,
        "p95_ms": 1000 * benchmark.percentile(times, .95) if times else None,
        "p99_ms": 1000 * benchmark.percentile(times, .99) if times else None,
        "errors": errors,
        "timeouts": errors.count("timeout"),
        "warmup_errors": [error for _, error in warmup if error is not None],
        "request_timeout_seconds": timeout,
        "cpu": cpu,
    }


def pathstats(log):
    lines = Path(log).read_text(encoding="utf-8", errors="replace").splitlines()
    selected = [line for line in lines if line.startswith("pathstats role=")]
    if not selected:
        return None
    values = {}
    for key, value in re.findall(r"(\w+)=([0-9.]+)", selected[-1]):
        values[key] = float(value) if "." in value else int(value)
    return values


def quic_config(run, count, origin_tcp, origin_udp, server_io=1, tcp_chunk=0, max_datagram=0):
    public = dual_port(origin_tcp, origin_udp)
    write_config(run, quic_port(public), public, public, origin_tcp, origin_udp)
    extra = ""
    if tcp_chunk:
        extra += f"  tcpChunk: {tcp_chunk}\n"
    if max_datagram:
        extra += f"  maxDatagram: {max_datagram}\n"
    client_cfg = run / "client.yml"
    yaml = client_cfg.read_text(encoding="ascii")
    start, end = yaml.index("  - id: dns"), yaml.index("limits:")
    yaml = yaml[:start] + yaml[end:]
    if count > 1:
        yaml = yaml.replace("  clientId: office", f"  clientId: office\n  connections: {count}")
    if extra:
        yaml = yaml.replace("limits:\n", "limits:\n" + extra, 1)
    client_cfg.write_text(yaml, encoding="ascii")
    server_cfg = run / "server.yml"
    yaml = server_cfg.read_text(encoding="ascii")
    if count > 1:
        yaml = yaml.replace("limits:\n", f"limits:\n  sessionsPerClient: {count}\n", 1)
    if server_io:
        yaml = yaml.replace("limits:\n", f"limits:\n  ioThreads: {server_io}\n", 1)
    if extra:
        yaml = yaml.replace("limits:\n", "limits:\n" + extra, 1)
    server_cfg.write_text(yaml, encoding="ascii")
    return public, client_cfg, server_cfg


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--connections", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--concurrency", type=int, nargs="+", default=[4, 16])
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--payload-kib", type=int, default=128)
    parser.add_argument("--pathstats-ms", type=int, default=0)
    parser.add_argument("--warmup", type=int, default=0)
    parser.add_argument("--server-io", type=int, default=1)
    parser.add_argument("--tcp-chunk", type=int, default=0)
    parser.add_argument("--max-datagram", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=benchmark.DEFAULT_REQUEST_TIMEOUT,
                        help="hard per-request deadline in seconds")
    parser.add_argument("--skip-legacy", action="store_true")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    payload = (bytes(range(256)) * 4) * args.payload_kib
    run_root = Path(tempfile.mkdtemp(prefix="profile-", dir=TMP))
    print(f"Artifacts: {run_root}", flush=True)
    setup_identity(run_root)
    if args.pathstats_ms > 0:
        e2e.ENV["JAVA_TOOL_OPTIONS"] = f"-Dtunnel.pathstats.ms={args.pathstats_ms}"
    report = {"host": os.uname().nodename, "logical_cpus": os.cpu_count(),
              "payload_kib": args.payload_kib, "requests": args.requests,
              "request_timeout_seconds": args.timeout, "results": {}}
    with EchoServer((HOST, 0), Echo) as origin:
        import threading
        thread = threading.Thread(target=origin.serve_forever, daemon=True)
        thread.start()
        try:
            origin_tcp = origin.server_address[1]
            origin_udp = e2e.udp_port(origin_tcp)
            for count in args.connections:
                name = f"quic-{count}-io{args.server_io}-chunk{args.tcp_chunk or 16384}-md{args.max_datagram or 1350}"
                run = run_root / name
                run.mkdir()
                for item in ("identity.p12", "public.pem"):
                    (run / item).write_bytes((run_root / item).read_bytes())
                public, client_cfg, server_cfg = quic_config(run, count, origin_tcp, origin_udp,
                                                               args.server_io, args.tcp_chunk, args.max_datagram)
                server_log, client_log = run / "server.log", run / "client.log"
                with process("server", server_cfg, server_log, benchmark=True) as server:
                    await_log(server_log, "server=LISTENING")
                    with process("client", client_cfg, client_log, benchmark=True) as client:
                        await_log(client_log, "client=office state=READY session=", count=count)
                        ready_by_echo(public)
                        report["results"][name] = {
                            "measurements": [measure(public, (server.pid, client.pid), c, payload, args.requests,
                                                    args.warmup, args.timeout)
                                             for c in args.concurrency],
                            "server_pathstats": pathstats(server_log),
                            "client_pathstats": pathstats(client_log),
                        }
            if args.skip_legacy:
                args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                print("wrote", args.output, flush=True)
                return
            run = run_root / "legacy"
            run.mkdir()
            (run / "auth.token").write_text(secrets.token_hex(32), encoding="ascii")
            for item in ("cert.pem", "key.pem"):
                (run / item).write_bytes((run_root / item).read_bytes())
            public = e2e.tcp_port(origin_tcp)
            legacy_config(run, public, origin_tcp)
            with legacy_process(run, "server") as server:
                await_log(run / "legacy-server.log", "Server ready:")
                with legacy_process(run, "client") as client:
                    ready_by_echo(public)
                    report["results"]["legacy"] = {
                        "measurements": [measure(public, (server.pid, client.pid), c, payload, args.requests,
                                                args.warmup, args.timeout)
                                         for c in args.concurrency],
                    }
        finally:
            origin.shutdown()
            thread.join(timeout=2)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
