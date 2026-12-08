"""Loopback profile helper: CPU time per process and optional JFR recordings."""
import argparse
import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
import socket
import socketserver
import subprocess
import tempfile
import threading
import time

import benchmark
import e2e
from benchmark import Echo, legacy_config, legacy_process, measure, ready_by_echo
from e2e import HOST, JAVA, TMP, await_log, port, process, setup_identity, write_config

JCMD = str(Path(JAVA[0]).with_name("jcmd.exe"))
JFR_DIR = Path("E:/quic-profile")
AP_LIB = "D:/IntelliJ IDEA 2024.3.2/lib/async-profiler/amd64/libasyncProfiler.dll"
AP_CLASSES = Path("build/tmp/attach")
AP_ATTACH = AP_CLASSES / "Attach.class"


class FILETIME(ctypes.Structure):
    _fields_ = [("low", wintypes.DWORD), ("high", wintypes.DWORD)]


KERNEL32 = ctypes.WinDLL("kernel32", use_last_error=True)
KERNEL32.OpenProcess.restype = wintypes.HANDLE
KERNEL32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
KERNEL32.GetProcessTimes.argtypes = [wintypes.HANDLE, ctypes.POINTER(FILETIME),
                                     ctypes.POINTER(FILETIME), ctypes.POINTER(FILETIME),
                                     ctypes.POINTER(FILETIME)]


def cpu_seconds(pid):
    handle = KERNEL32.OpenProcess(0x1000 | 0x0400, False, int(pid))
    if not handle:
        return None
    try:
        creation, exit_time, kernel, user = FILETIME(), FILETIME(), FILETIME(), FILETIME()
        if not KERNEL32.GetProcessTimes(handle, ctypes.byref(creation), ctypes.byref(exit_time),
                                        ctypes.byref(kernel), ctypes.byref(user)):
            return None
        def value(ft):
            return ((ft.high << 32) | ft.low) / 10_000_000.0
        return value(kernel) + value(user)
    finally:
        KERNEL32.CloseHandle(handle)


def jcmd(pid, *args):
    result = subprocess.run([JCMD, str(pid), *args], capture_output=True, text=True, timeout=20)
    if result.returncode != 0:
        raise RuntimeError(result.stdout + result.stderr)
    return result.stdout.strip()


def start_jfr(pid, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    output = jcmd(pid, "JFR.start", "name=profile", "settings=profile", f"filename={path.as_posix()}")
    return output


def stop_jfr(pid, path):
    dump = jcmd(pid, "JFR.dump", "name=profile", f"filename={path.as_posix()}")
    output = jcmd(pid, "JFR.stop", "name=profile")
    return [dump, output], path.exists(), path.stat().st_size if path.exists() else 0


def ensure_attach():
    if AP_ATTACH.exists():
        return
    AP_CLASSES.mkdir(parents=True, exist_ok=True)
    source = AP_CLASSES / "Attach.java"
    source.write_text("""import com.sun.tools.attach.VirtualMachine;
public class Attach {
  public static void main(String[] args) throws Exception {
    VirtualMachine vm = VirtualMachine.attach(args[0]);
    try { vm.loadAgentPath(args[1], args.length > 2 ? args[2] : null); }
    finally { vm.detach(); }
  }
}
""", encoding="ascii")
    subprocess.run([str(Path(JAVA[0]).with_name("javac.exe")), "-d", str(AP_CLASSES), str(source)],
                   check=True, capture_output=True, text=True)


def ap(pid, options):
    ensure_attach()
    result = subprocess.run([JAVA[0], "-cp", str(AP_CLASSES), "Attach", str(pid), AP_LIB, options],
                            capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        raise RuntimeError(result.stdout + result.stderr)
    return result.stdout.strip()


def start_ap(pid, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    return ap(pid, f"start,event=cpu,interval=1ms,threads,file={path.as_posix()}")


def stop_ap(pid, path):
    output = ap(pid, f"stop,file={path.as_posix()}")
    return output, path.exists(), path.stat().st_size if path.exists() else 0


def snapshot(pids):
    return {name: cpu_seconds(pid) for name, pid in pids.items()}


def run_quic(run, remote, origin_port, concurrency, requests, jfr, ap_enabled):
    config = run / "client.yml"
    yaml = config.read_text(encoding="ascii")
    start, end = yaml.index("  - id: dns"), yaml.index("limits:")
    config.write_text(yaml[:start] + yaml[end:], encoding="ascii")
    server_log, client_log = run / "quic-server.log", run / "quic-client.log"
    with process("server", run / "server.yml", server_log, benchmark=True) as server:
        await_log(server_log, "server=LISTENING")
        with process("client", config, client_log, benchmark=True) as client:
            await_log(client_log, "client=office state=READY session=")
            ready_by_echo(remote)
            pids = {"server": server.pid, "client": client.pid, "python": os.getpid()}
            rows = []
            for value in concurrency:
                if jfr:
                    start_jfr(server.pid, JFR_DIR / f"quic-server-c{value}.jfr")
                    start_jfr(client.pid, JFR_DIR / f"quic-client-c{value}.jfr")
                if ap_enabled:
                    start_ap(server.pid, JFR_DIR / f"ap-server-c{value}.collapsed")
                    start_ap(client.pid, JFR_DIR / f"ap-client-c{value}.collapsed")
                before = snapshot(pids)
                call_start = time.perf_counter()
                result = measure(remote, (server.pid, client.pid), value, PAYLOAD, requests)
                call_wall = time.perf_counter() - call_start
                after = snapshot(pids)
                if ap_enabled:
                    ap_info = {
                        "server": stop_ap(server.pid, JFR_DIR / f"ap-server-c{value}.collapsed"),
                        "client": stop_ap(client.pid, JFR_DIR / f"ap-client-c{value}.collapsed"),
                    }
                else:
                    ap_info = None
                if jfr:
                    jfr_info = {
                        "server": stop_jfr(server.pid, JFR_DIR / f"quic-server-c{value}.jfr"),
                        "client": stop_jfr(client.pid, JFR_DIR / f"quic-client-c{value}.jfr"),
                    }
                else:
                    jfr_info = None
                cpu = {name: round(after[name] - before[name], 3)
                       for name in pids if before[name] is not None and after[name] is not None}
                row = {
                    "concurrency": value,
                    "results": result,
                    "cpu_seconds": cpu,
                    "cpu_utilization": {name: round(cpu[name] / call_wall, 3) for name in cpu},
                    "call_wall_seconds": round(call_wall, 3),
                    "jfr": jfr_info,
                    "ap": ap_info,
                }
                rows.append(row)
                print(json.dumps({k: row[k] for k in ("concurrency", "cpu_seconds", "cpu_utilization")}), flush=True)
                print("Mbps", round(result["bidirectional_megabit_s"], 2),
                      "p95", result["p95_ms"], "failures", len(result["errors"]), flush=True)
            return rows


def run_legacy(run, remote, origin_port, concurrency, requests):
    legacy_config(run, remote, origin_port)
    with legacy_process(run, "server") as server:
        await_log(run / "legacy-server.log", "Server ready:")
        with legacy_process(run, "client") as client:
            ready_by_echo(remote)
            pids = {"server": server.pid, "client": client.pid, "python": os.getpid()}
            rows = []
            for value in concurrency:
                before = snapshot(pids)
                call_start = time.perf_counter()
                result = measure(remote, (server.pid, client.pid), value, PAYLOAD, requests)
                call_wall = time.perf_counter() - call_start
                after = snapshot(pids)
                cpu = {name: round(after[name] - before[name], 3)
                       for name in pids if before[name] is not None and after[name] is not None}
                row = {
                    "concurrency": value,
                    "results": result,
                    "cpu_seconds": cpu,
                    "cpu_utilization": {name: round(cpu[name] / call_wall, 3) for name in cpu},
                    "call_wall_seconds": round(call_wall, 3),
                }
                rows.append(row)
                print(json.dumps({k: row[k] for k in ("concurrency", "cpu_seconds", "cpu_utilization")}), flush=True)
                print("Mbps", round(result["bidirectional_megabit_s"], 2),
                      "p95", result["p95_ms"], "failures", len(result["errors"]), flush=True)
            return rows


PAYLOAD = b""


def main():
    global PAYLOAD
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--payload-kib", type=int, default=128)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 4, 16])
    parser.add_argument("--implementation", choices=["quic", "legacy", "both"], default="quic")
    parser.add_argument("--jfr", action="store_true")
    parser.add_argument("--ap", action="store_true")
    args = parser.parse_args()
    PAYLOAD = (bytes(range(256)) * 4) * args.payload_kib

    if args.jfr:
        # JFR's native repository cannot handle a non-ASCII java.io.tmpdir.
        ascii_tmp = JFR_DIR / "tmp"
        ascii_tmp.mkdir(parents=True, exist_ok=True)
        e2e.JAVA[:] = [f"-Djava.io.tmpdir={ascii_tmp.as_posix()}"
                       if arg.startswith("-Djava.io.tmpdir=") else arg for arg in e2e.JAVA]

    run = Path(tempfile.mkdtemp(prefix="profile-", dir=TMP))
    print("Artifacts:", run, flush=True)
    setup_identity(run)
    report = {"run": str(run), "payload_bytes_per_direction": len(PAYLOAD),
              "requests": args.requests, "concurrency": args.concurrency,
              "jfr": args.jfr, "ap": args.ap, "results": {}}
    with socketserver.ThreadingTCPServer((HOST, 0), Echo) as origin:
        origin.daemon_threads = True
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        try:
            origin_port = origin.server_address[1]
            if args.implementation in ("quic", "both"):
                remote = port(socket.SOCK_STREAM)
                write_config(run, port(socket.SOCK_DGRAM), remote, remote, origin_port, port(socket.SOCK_DGRAM))
                report["results"]["quic"] = run_quic(run, remote, origin_port, args.concurrency,
                                                     args.requests, args.jfr, args.ap)
            if args.implementation in ("legacy", "both"):
                remote = port(socket.SOCK_STREAM)
                report["results"]["legacy"] = run_legacy(run, remote, origin_port, args.concurrency, args.requests)
        finally:
            origin.shutdown()
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("wrote", args.output, flush=True)


if __name__ == "__main__":
    main()
