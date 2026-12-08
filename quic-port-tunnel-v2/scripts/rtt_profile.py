"""Local 134 ms RTT emulation with a transparent UDP delay proxy and QUIC path stats."""
import argparse
import heapq
import json
import os
from pathlib import Path
import selectors
import socket
import socketserver
import tempfile
import threading
import time

import e2e
from benchmark import Echo, measure, ready_by_echo
from e2e import HOST, TMP, await_log, port, process, setup_identity, write_config


class DelayProxy:
    def __init__(self, listen_port, server_port, delay_ms):
        self.delay = delay_ms / 1000.0
        self.front = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.front.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        self.front.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
        self.front.bind((HOST, listen_port))
        self.front.setblocking(False)
        self.back = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.back.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        self.back.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
        self.back.bind((HOST, 0))
        self.back.setblocking(False)
        self.server = (HOST, server_port)
        self.client = None
        self.queue = []
        self.sequence = 0
        self.running = True
        self.forwarded = 0
        self.dropped = 0
        self.thread = threading.Thread(target=self.run, name="udp-delay-proxy", daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.running = False
        self.thread.join(2)
        self.front.close()
        self.back.close()

    def schedule(self, outgoing, data, destination):
        self.sequence += 1
        heapq.heappush(self.queue, (time.monotonic() + self.delay, self.sequence, outgoing, data, destination))

    def run(self):
        selector = selectors.DefaultSelector()
        selector.register(self.front, selectors.EVENT_READ, "front")
        selector.register(self.back, selectors.EVENT_READ, "back")
        while self.running:
            timeout = 0.05
            if self.queue:
                timeout = max(0.0, min(timeout, self.queue[0][0] - time.monotonic()))
            for key, _ in selector.select(timeout):
                incoming = key.data
                sock = key.fileobj
                while True:
                    try:
                        data, sender = sock.recvfrom(65535)
                    except BlockingIOError:
                        break
                    except OSError:
                        break
                    if incoming == "front":
                        self.client = sender
                        self.schedule(self.back, data, self.server)
                    elif self.client is not None:
                        self.schedule(self.front, data, self.client)
            now = time.monotonic()
            while self.queue and self.queue[0][0] <= now:
                _, _, outgoing, data, destination = heapq.heappop(self.queue)
                try:
                    outgoing.sendto(data, destination)
                    self.forwarded += 1
                except OSError:
                    self.dropped += 1
        selector.close()


def parse_stats(log):
    stats = []
    if not log.exists():
        return stats
    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.startswith("pathstats "):
            continue
        fields = dict(part.split("=", 1) for part in line.split()[1:] if "=" in part)
        try:
            stats.append({
                "role": fields["role"], "rtt_us": int(fields["rtt"]), "cwnd": int(fields["cwnd"]),
                "delivery": int(fields["delivery"]), "sent": int(fields["sent"]),
                "recv": int(fields["recv"]), "lost": int(fields["lost"]),
                "retrans": int(fields["retrans"]), "pmtu": int(fields["pmtu"]),
            })
        except (KeyError, ValueError):
            pass
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--delay-ms", type=int, default=67)
    parser.add_argument("--requests", type=int, default=400)
    parser.add_argument("--payload-kib", type=int, default=128)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[16])
    args = parser.parse_args()

    index = e2e.JAVA.index("tunnel.quic.bootstrap.Main")
    e2e.JAVA.insert(index, "-Dtunnel.pathstats.ms=500")

    run = Path(tempfile.mkdtemp(prefix="rtt-", dir=TMP))
    print("Artifacts:", run, flush=True)
    setup_identity(run)
    payload = (bytes(range(256)) * 4) * args.payload_kib
    report = {"run": str(run), "delay_ms_one_way": args.delay_ms,
              "requests": args.requests, "payload_bytes_per_direction": len(payload), "runs": []}
    with socketserver.ThreadingTCPServer((HOST, 0), Echo) as origin:
        origin.daemon_threads = True
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        origin_port = origin.server_address[1]
        quic = port(socket.SOCK_DGRAM)
        relay = port(socket.SOCK_DGRAM)
        remote = port(socket.SOCK_STREAM)
        write_config(run, quic, remote, remote, origin_port, port(socket.SOCK_DGRAM))
        client_config = run / "client.yml"
        yaml = client_config.read_text(encoding="ascii")
        yaml = yaml[:yaml.index("  - id: dns")] + yaml[yaml.index("limits:"):]
        yaml = yaml.replace(f"endpoint: {HOST}:{quic}", f"endpoint: {HOST}:{relay}")
        client_config.write_text(yaml, encoding="ascii")
        proxy = DelayProxy(relay, quic, args.delay_ms)
        proxy.start()
        try:
            with process("server", run / "server.yml", run / "quic-server.log", benchmark=True) as server:
                await_log(run / "quic-server.log", "server=LISTENING")
                with process("client", client_config, run / "quic-client.log", benchmark=True) as client:
                    await_log(run / "quic-client.log", "client=office state=READY session=")
                    ready_by_echo(remote, deadline=30)
                    for concurrency in args.concurrency:
                        result = measure(remote, (server.pid, client.pid), concurrency, payload, args.requests)
                        report["runs"].append({"concurrency": concurrency, "result": result})
                        print(concurrency, "Mbps", round(result["bidirectional_megabit_s"], 2),
                              "p95", result["p95_ms"], "errors", len(result["errors"]), flush=True)
                    client_log = run / "quic-client.log"
                    server_log = run / "quic-server.log"
                    report["client_stats"] = parse_stats(client_log)
                    report["server_stats"] = parse_stats(server_log)
                    report["proxy"] = {"forwarded": proxy.forwarded, "dropped": proxy.dropped}
        finally:
            proxy.stop()
            origin.shutdown()
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("wrote", args.output, flush=True)


if __name__ == "__main__":
    main()
