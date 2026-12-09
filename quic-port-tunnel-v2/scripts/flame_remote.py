"""Remote flamegraph capture for the QUIC data path.

Runs the QUIC server/client, attaches async-profiler to both processes while a
fixed 128 KiB echo load is in flight, and stops the profiler before teardown.
Outputs collapsed stacks that can be rendered with Brendan Gregg's flamegraph.pl.
"""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time

import benchmark
import e2e
from benchmark import Echo, EchoServer, ready_by_echo
from e2e import HOST, TMP, await_log, process, setup_identity
from profile_remote import quic_config

ASPROF = "/tmp/ap/async-profiler-4.6-linux-x64/bin/asprof"


def asprof(*args):
    result = subprocess.run([ASPROF, *map(str, args)], capture_output=True, text=True, timeout=30)
    return result.returncode, (result.stdout + result.stderr).strip()


def start_profile(pid, output):
    output.parent.mkdir(parents=True, exist_ok=True)
    attempts = [
        ("cpu", ["-e", "cpu", "-i", "1000000", "-t", "--cstack", "fp", "-F", "mixed"]),
        ("cpu-dwarf", ["-e", "cpu", "-i", "1000000", "-t", "--cstack", "dwarf", "-F", "mixed"]),
        ("itimer", ["-e", "itimer", "-i", "1000000", "-t", "--cstack", "fp", "-F", "mixed"]),
        ("wall", ["-e", "wall", "-i", "5000000", "-t"]),
    ]
    notes = []
    for name, options in attempts:
        code, text = asprof("start", *options, "-o", "collapsed", "-f", str(output), pid)
        notes.append({"event": name, "code": code, "output": text})
        if code == 0:
            return name, notes
    raise RuntimeError(json.dumps(notes, ensure_ascii=False))


def stop_profile(pid, output):
    code, text = asprof("stop", "-o", "collapsed", "-f", str(output), pid)
    return {"code": code, "output": text}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--outdir", type=Path, required=True)
    parser.add_argument("--requests", type=int, default=800)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--payload-kib", type=int, default=128)
    parser.add_argument("--seconds", type=int, default=0, help="fixed profile window; 0 = until load ends")
    parser.add_argument("--warmup", type=int, default=400)
    args = parser.parse_args()

    payload = (bytes(range(256)) * 4) * args.payload_kib
    run_root = Path(tempfile.mkdtemp(prefix="flame-", dir=TMP))
    args.outdir.mkdir(parents=True, exist_ok=True)
    print(f"Artifacts: {run_root}  flameout={args.outdir}", flush=True)
    setup_identity(run_root)

    report = {"host": os.uname().nodename, "logical_cpus": os.cpu_count(),
              "payload_kib": args.payload_kib, "requests": args.requests,
              "concurrency": args.concurrency, "profiles": {}}
    with EchoServer((HOST, 0), Echo) as origin:
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        try:
            origin_tcp = origin.server_address[1]
            origin_udp = e2e.udp_port(origin_tcp)
            run = run_root / "quic-1"
            run.mkdir()
            for item in ("identity.p12", "public.pem"):
                (run / item).write_bytes((run_root / item).read_bytes())
            public, client_cfg, server_cfg = quic_config(run, 1, origin_tcp, origin_udp)
            server_log, client_log = run / "server.log", run / "client.log"
            with process("server", server_cfg, server_log, benchmark=True) as server:
                await_log(server_log, "server=LISTENING")
                with process("client", client_cfg, client_log, benchmark=True) as client:
                    await_log(client_log, "client=office state=READY session=")
                    ready_by_echo(public)
                    if args.warmup > 0:
                        benchmark.measure(public, (server.pid, client.pid), args.concurrency, payload, args.warmup)
                        print("warmup", args.warmup, "requests done", flush=True)
                        time.sleep(1.0)
                    server_out = args.outdir / "server.collapsed"
                    client_out = args.outdir / "client.collapsed"
                    report["profiles"]["server"] = {"pid": server.pid, "start": start_profile(server.pid, server_out)}
                    report["profiles"]["client"] = {"pid": client.pid, "start": start_profile(client.pid, client_out)}
                    # Let the profiler attach and settle before the measured load.
                    time.sleep(1.0)
                    if args.seconds > 0:
                        time.sleep(args.seconds)
                    else:
                        result = benchmark.measure(public, (server.pid, client.pid),
                                                   args.concurrency, payload, args.requests)
                        report["measurement"] = result
                        print("Mbps", round(result["bidirectional_megabit_s"], 2),
                              "p95", round(result["p95_ms"] or 0, 2),
                              "successes", result["successes"], flush=True)
                    report["profiles"]["server"]["stop"] = stop_profile(server.pid, server_out)
                    report["profiles"]["client"]["stop"] = stop_profile(client.pid, client_out)
                    time.sleep(0.5)
                    for name in ("server", "client"):
                        path = args.outdir / f"{name}.collapsed"
                        report["profiles"][name]["file"] = str(path)
                        report["profiles"][name]["bytes"] = path.stat().st_size if path.exists() else 0
        finally:
            origin.shutdown()
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
