import concurrent.futures
import contextlib
import hashlib
import http.client
import http.server
import os
from pathlib import Path
import secrets
import shutil
import socket
import socketserver
import subprocess
import tempfile
import time
import panel
import pressure
from udp_pressure import Link, run_udp_pressure

ROOT = Path(__file__).resolve().parent.parent
HOST = "127.0.0.1"
TRANSPORT = os.environ.get("TUNNEL_TRANSPORT", "quic").strip().lower()
TMP = ROOT / "build" / "tmp"
TMP.mkdir(parents=True, exist_ok=True)
ENV = dict(os.environ, TMP=str(TMP), TEMP=str(TMP), TMPDIR=str(TMP))
def java_binary():
    runtime = subprocess.run(["java", "-XshowSettings:properties", "-version"], env=ENV,
                             capture_output=True, text=True, errors="replace", check=True)
    for line in runtime.stderr.splitlines():
        if line.strip().startswith("java.home = "):
            java_home = Path(line.split("=", maxsplit=1)[1].strip())
            return str(java_home / "bin" / ("java.exe" if os.name == "nt" else "java"))
    raise RuntimeError("Cannot locate the JVM executable")


JAVA = [java_binary(), "-Dfile.encoding=UTF-8", f"-Djava.io.tmpdir={TMP}", f"-Dio.netty.native.workdir={TMP}",
        "-Dtunnel.metrics.ms=250", "-Dio.netty.leakDetection.level=paranoid", f"-XX:ErrorFile={TMP / 'hs_err_pid%p.log'}", "-cp",
        os.pathsep.join(["build/classes", "build/test-classes", "lib/*"]), "tunnel.quic.bootstrap.Main"]


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.sendall(b"welcome")
        message = read_all(self.request)
        self.request.sendall(hashlib.sha256(message).digest())


class OriginServer(socketserver.ThreadingTCPServer):
    """Backlog is applied during __init__/listen, so it must be a class attribute."""
    daemon_threads = True
    request_queue_size = 128


class OriginHttpServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


class Web(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.path.encode("ascii")
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def web_run(run, origin, pool):
    web = run / "http"
    web.mkdir()
    for name in ("identity.p12", "public.pem"):
        shutil.copyfile(run / name, web / name)
    public = tcp_port(origin)
    write_config(web, quic_port(public), public, public, origin, port(socket.SOCK_DGRAM))
    config = web / "client.yml"
    yaml = config.read_text(encoding="ascii")
    config.write_text(yaml[:yaml.index("  - id: dns")] + yaml[yaml.index("limits:"):], encoding="ascii")
    server_log, client_log = web / "server.log", web / "client.log"

    def http_request(path):
        connection = http.client.HTTPConnection(HOST, public, timeout=5)
        try:
            connection.request("GET", path)
            response = connection.getresponse()
            assert response.status == 200 and response.read() == path.encode("ascii")
        finally:
            connection.close()

    with process("server", web / "server.yml", server_log):
        await_log(server_log, "server=LISTENING")
        with process("client", config, client_log):
            await_log(client_log, "client=office state=READY session=")
            for result in pool.map(http_request, ("/first", "/second")):
                assert result is None
    print("PASS concurrent plain HTTP visitors sharing the same published TCP port", flush=True)


class UdpEcho(socketserver.BaseRequestHandler):
    def handle(self):
        packet, sock = self.request
        sock.sendto(packet, self.client_address)


def read_all(sock):
    chunks = []
    while True:
        segment = sock.recv(65536)
        if not segment:
            return b"".join(chunks)
        chunks.append(segment)


def read_size(sock, amount):
    chunks = bytearray()
    while len(chunks) < amount:
        segment = sock.recv(amount - len(chunks))
        if not segment:
            raise EOFError(bytes(chunks))
        chunks.extend(segment)
    return bytes(chunks)


def port(kind):
    with socket.socket(type=kind) as sock:
        sock.bind((HOST, 0))
        return sock.getsockname()[1]


def quic_port(*avoid):
    """UDP and TCP ephemeral probes can return the same number; keep QUIC distinct."""
    while True:
        candidate = port(socket.SOCK_DGRAM)
        if candidate not in avoid:
            return candidate


def tcp_port(*avoid):
    """Keep a published TCP/UDP number away from already-bound origin sockets."""
    while True:
        candidate = port(socket.SOCK_STREAM)
        if candidate not in avoid:
            return candidate


def dual_port(*avoid):
    """Find one number free for both TCP and UDP; Windows excludes UDP ranges."""
    while True:
        candidate = tcp_port(*avoid)
        with socket.socket(type=socket.SOCK_DGRAM) as probe:
            try:
                probe.bind((HOST, candidate))
            except OSError:
                continue
        return candidate


def udp_port(*avoid):
    while True:
        candidate = port(socket.SOCK_DGRAM)
        if candidate not in avoid:
            return candidate


@contextlib.contextmanager
def process(name, config, logfile, benchmark=False):
    command = [arg for arg in JAVA if not benchmark or not arg.startswith(('-Dtunnel.metrics.ms=', '-Dio.netty.leakDetection.level='))]
    with logfile.open("wb") as out:
        proc = subprocess.Popen(command + [name, str(config)], cwd=ROOT, env=ENV,
                                stdout=out, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def await_log(logfile, needle, count=1, timeout=12):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if logfile.exists() and logfile.read_text(encoding="utf-8", errors="replace").count(needle) >= count:
            return
        time.sleep(0.05)
    raise AssertionError(f"{needle} missing in {logfile}\n{logfile.read_text(encoding='utf-8', errors='replace')}")


def setup_identity(run):
    openssl = shutil.which("openssl")
    if not openssl:
        raise RuntimeError("OpenSSL is required to generate temporary identities")
    def call(args):
        subprocess.run([openssl] + args, cwd=run, env=ENV, check=True, capture_output=True)
    (run / "openssl.cnf").write_text("[req]\ndistinguished_name = dn\n[dn]\n", encoding="ascii")
    call(["req", "-config", "openssl.cnf", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
          "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
          "-days", "2", "-keyout", "key.pem", "-out", "cert.pem"])
    call(["pkcs12", "-export", "-name", "tunnel", "-inkey", "key.pem",
          "-in", "cert.pem", "-out", "identity.p12", "-passout", "pass:"])
    subprocess.run(JAVA + ["public-key", str(run / "identity.p12"), str(run / "public.pem")],
                   cwd=ROOT, env=ENV, check=True)


def write_config(run, quic, tcp, udp, local_tcp, local_udp):
    (run / "auth.token").write_text(secrets.token_hex(32), encoding="ascii")
    server = f"""transport: {TRANSPORT}
listen: {HOST}:{quic}
bindAddress: {HOST}
identityFile: identity.p12
clients:
  office:
    credentialFile: auth.token
    protocols: [tcp, udp]
    ports: [{tcp}, {udp}]
limits:
  heartbeatMillis: 250
  deadMillis: 1500
  udpIdleMillis: 700
"""
    client = f"""transport: {TRANSPORT}
server:
  endpoint: {HOST}:{quic}
  trustedPublicKeyFile: public.pem
  clientId: office
  credentialFile: auth.token
mappings:
  - id: website
    protocol: tcp
    remotePort: {tcp}
    localAddress: {HOST}:{local_tcp}
  - id: dns
    protocol: udp
    remotePort: {udp}
    localAddress: {HOST}:{local_udp}
limits:
  heartbeatMillis: 250
  deadMillis: 1500
  udpIdleMillis: 700
"""
    (run / "server.yml").write_text(server, encoding="ascii")
    (run / "client.yml").write_text(client, encoding="ascii")


def enable_panel(run, server_panel, client_panel, token):
    (run / "panel.token").write_text(token, encoding="ascii")
    for name, listen in (("server.yml", server_panel), ("client.yml", client_panel)):
        path = run / name
        text = path.read_text(encoding="ascii")
        path.write_text(text + f"panel:\n  listen: {HOST}:{listen}\n"
                              "  tokenFile: panel.token\n  refreshMillis: 250\n",
                        encoding="ascii")


def panel_run(run, local_tcp, local_udp):
    group = run / "panel"
    group.mkdir()
    for name in ("identity.p12", "public.pem"):
        shutil.copyfile(run / name, group / name)
    public = dual_port(local_tcp, local_udp)
    tunnel = quic_port(public)
    write_config(group, tunnel, public, public, local_tcp, local_udp)
    server_panel = tcp_port(public)
    client_panel = tcp_port(public, server_panel)
    token = secrets.token_hex(16)
    enable_panel(group, server_panel, client_panel, token)
    secret = (group / "auth.token").read_text(encoding="ascii").strip()
    server_log, client_log = group / "server.log", group / "client.log"
    with process("server", group / "server.yml", server_log):
        await_log(server_log, "server=LISTENING")
        await_log(server_log, f"panel=LISTENING role=server listen={HOST}:{server_panel}")
        with process("client", group / "client.yml", client_log):
            await_log(client_log, "client=office state=READY session=")
            await_log(client_log, f"panel=LISTENING role=client listen={HOST}:{client_panel}")
            panel.verify(server_panel, client_panel, token, TRANSPORT, public, public, secret,
                         endpoint_port=tunnel, save=True)
            traffic, _ = panel.soak(server_panel, client_panel, token, 10,
                                    lambda: tcp_call(public, b"panel-soak"))
            assert traffic >= 10, traffic
            print("PASS panel 20 pollers + 2 SSE clients under live forwarding for 10 s", flush=True)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if listener_released(server_panel) and listener_released(client_panel):
            break
        time.sleep(0.05)
    else:
        raise AssertionError("panel ports were not released")
    print("PASS panel shutdown releases both HTTP ports", flush=True)


def listener_released(number):
    """A refused connection proves the listener is gone; TIME_WAIT does not mask it."""
    with socket.socket() as probe:
        probe.settimeout(0.5)
        return probe.connect_ex((HOST, number)) != 0


def port_is_free(number):
    with socket.socket(type=socket.SOCK_STREAM) as probe:
        if os.name == "nt":
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        probe.bind((HOST, number))


def multi_connection(run, local_tcp, local_udp):
    multi = run / "multi"
    multi.mkdir()
    for name in ("identity.p12", "public.pem"):
        shutil.copyfile(run / name, multi / name)
    public = dual_port(local_tcp, local_udp)
    write_config(multi, quic_port(public), public, public, local_tcp, local_udp)
    client_cfg = multi / "client.yml"
    yaml = client_cfg.read_text(encoding="ascii")
    client_cfg.write_text(yaml.replace("  clientId: office", "  clientId: office\n  connections: 4"),
                          encoding="ascii")
    server_cfg = multi / "server.yml"
    yaml = server_cfg.read_text(encoding="ascii")
    server_cfg.write_text(yaml.replace("limits:\n  heartbeatMillis: 250",
                                       "limits:\n  sessionsPerClient: 4\n  heartbeatMillis: 250"),
                          encoding="ascii")
    server_log, client_log = multi / "server.log", multi / "client.log"
    with process("server", server_cfg, server_log):
        await_log(server_log, "server=LISTENING")
        with process("client", client_cfg, client_log):
            await_log(client_log, "client=office state=READY session=", count=4)
            import re
            threads = set(re.findall(r"thread=(\S+)", client_log.read_text(encoding="utf-8", errors="replace")))
            assert len(threads) == 4, threads
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as visitors:
                futures = [visitors.submit(tcp_call, public, secrets.token_bytes(64 * 1024)) for _ in range(8)]
                for future in futures:
                    future.result()
            time.sleep(0.3)
            metrics = pressure.metrics(server_log)
            assert metrics.get("bindings") == 2, metrics
            assert metrics.get("sessions") == 4, metrics
            served = {key for key, value in metrics.items()
                      if key.startswith("served.tcp.") and value > 0}
            assert len(served) >= 3, metrics
            print(f"PASS four QUIC links share one TCP/UDP binding, {len(served)} sessions served visitors",
                  flush=True)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            metrics = pressure.metrics(server_log)
            if metrics.get("bindings", -1) == 0 and metrics.get("sessions", -1) == 0:
                break
            time.sleep(0.05)
        else:
            raise AssertionError(f"multi-connection port group did not release: {metrics}")
    print("PASS last link exit releases the shared binding and all sessions", flush=True)


def multi_server_parallel(run, local_tcp, local_udp):
    """服务端多 UDP socket/EventLoop 与客户端多连接共同分担数据面。R09"""
    if os.name == "nt":
        print("SKIP server multi-eventloop: SO_REUSEPORT is unavailable on this JDK", flush=True)
        return
    group = run / "server-multi"
    group.mkdir()
    for name in ("identity.p12", "public.pem"):
        shutil.copyfile(run / name, group / name)
    public = dual_port(local_tcp, local_udp)
    write_config(group, quic_port(public), public, public, local_tcp, local_udp)
    server_cfg = group / "server.yml"
    yaml = server_cfg.read_text(encoding="ascii")
    server_cfg.write_text(yaml.replace("limits:\n  heartbeatMillis: 250",
                                       "limits:\n  sessionsPerClient: 8\n  ioThreads: 2\n  heartbeatMillis: 250"),
                          encoding="ascii")
    client_cfg = group / "client.yml"
    yaml = client_cfg.read_text(encoding="ascii")
    client_cfg.write_text(yaml.replace("  clientId: office", "  clientId: office\n  connections: 8"),
                          encoding="ascii")
    server_log, client_log = group / "server.log", group / "client.log"
    with process("server", server_cfg, server_log):
        await_log(server_log, "server=LISTENING listeners=2")
        with process("client", client_cfg, client_log):
            await_log(client_log, "client=office state=READY session=", count=8, timeout=25)
            import re
            threads = set(re.findall(r"thread=(\S+)", server_log.read_text(encoding="utf-8", errors="replace")))
            assert len(threads) >= 2, threads
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as visitors:
                futures = [visitors.submit(tcp_call, public, secrets.token_bytes(64 * 1024)) for _ in range(8)]
                for future in futures:
                    future.result()
            for _ in range(2):
                with socket.socket(type=socket.SOCK_DGRAM) as visitor:
                    visitor.settimeout(5)
                    payload = secrets.token_bytes(512)
                    visitor.sendto(payload, (HOST, public))
                    assert visitor.recvfrom(2048)[0] == payload
            time.sleep(0.3)
            metrics = pressure.metrics(server_log)
            assert metrics.get("sessions") == 8, metrics
            assert metrics.get("bindings") == 2, metrics
            print(f"PASS server uses {len(threads)} QUIC EventLoops and serves TCP/UDP across them",
                  flush=True)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            metrics = pressure.metrics(server_log)
            if metrics.get("bindings", -1) == 0 and metrics.get("sessions", -1) == 0:
                break
            time.sleep(0.05)
        else:
            raise AssertionError(f"server multi-eventloop did not release: {metrics}")


def multi_owner_exit(run, local_tcp, local_udp):
    """端口组创建者退出后，剩余会话必须继续服务新的 TCP/UDP 访客。R09"""
    group = run / "owner-exit"
    group.mkdir()
    for name in ("identity.p12", "public.pem"):
        shutil.copyfile(run / name, group / name)
    public = dual_port(local_tcp, local_udp)
    write_config(group, quic_port(public), public, public, local_tcp, local_udp)
    server_cfg = group / "server.yml"
    yaml = server_cfg.read_text(encoding="ascii")
    server_cfg.write_text(yaml.replace("limits:\n  heartbeatMillis: 250",
                                       "limits:\n  sessionsPerClient: 4\n  heartbeatMillis: 250"),
                          encoding="ascii")
    base = (group / "client.yml").read_text(encoding="ascii")
    first_cfg, second_cfg = group / "client-a.yml", group / "client-b.yml"
    first_cfg.write_text(base.replace("  clientId: office", "  clientId: office\n  connections: 2"),
                         encoding="ascii")
    second_cfg.write_text(base.replace("  clientId: office", "  clientId: office\n  connections: 2"),
                          encoding="ascii")
    server_log, first_log, second_log = group / "server.log", group / "client-a.log", group / "client-b.log"

    def wait_metrics(predicate, message):
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            current = pressure.metrics(server_log)
            if predicate(current):
                return current
            time.sleep(0.05)
        raise AssertionError(f"{message}: {pressure.metrics(server_log)}")

    with process("server", server_cfg, server_log):
        await_log(server_log, "server=LISTENING")
        with process("client", first_cfg, first_log) as first:
            await_log(first_log, "client=office state=READY session=", count=2)
            with process("client", second_cfg, second_log):
                await_log(second_log, "client=office state=READY session=", count=2)
                wait_metrics(lambda m: m.get("sessions") == 4 and m.get("bindings") == 2,
                             "two clients did not share the port group")
                first.terminate()
                first.wait(timeout=10)
                wait_metrics(lambda m: m.get("sessions") == 2 and m.get("bindings") == 2,
                             "port group did not survive the creator exit")
                for _ in range(2):
                    tcp_call(public, secrets.token_bytes(4096))
                for _ in range(2):
                    with socket.socket(type=socket.SOCK_DGRAM) as visitor:
                        visitor.settimeout(5)
                        payload = secrets.token_bytes(512)
                        visitor.sendto(payload, (HOST, public))
                        assert visitor.recvfrom(2048)[0] == payload
                print("PASS remaining links serve TCP and UDP after the port-group creator exits",
                      flush=True)
        wait_metrics(lambda m: m.get("bindings", -1) == 0 and m.get("sessions", -1) == 0,
                     "port group did not release after both clients exit")
    print("PASS creator-exit cleanup leaves no binding or session", flush=True)


def registration_faults(run, tcp, udp):
    normal = (run / "client.yml").read_text(encoding="ascii")
    (run / "wrong.token").write_text(secrets.token_hex(32), encoding="ascii")
    (run / "wrong-auth.yml").write_text(normal.replace("auth.token", "wrong.token"), encoding="ascii")
    auth_log = run / "wrong-auth.log"
    with process("client", run / "wrong-auth.yml", auth_log):
        await_log(auth_log, " close=AUTH")
        port_is_free(tcp)
    wrong = run / "different-identity"
    wrong.mkdir()
    setup_identity(wrong)
    (run / "wrong-pin.yml").write_text(normal.replace("public.pem", "different-identity/public.pem"), encoding="ascii")
    pin_log = run / "wrong-pin.log"
    with process("client", run / "wrong-pin.yml", pin_log):
        await_log(pin_log, " close=TLS_HANDSHAKE")
        port_is_free(tcp)
    print("PASS wrong TLS public key and credentials leave the port closed", flush=True)

    with socket.socket(type=socket.SOCK_DGRAM) as occupied:
        if os.name == "nt":
            occupied.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        occupied.bind((HOST, udp))
        log = run / "rollback.log"
        with process("client", run / "client.yml", log):
            await_log(log, " close=BIND_FAILED")
            port_is_free(tcp)
    print("PASS OS bind failure rolls back earlier TCP listener", flush=True)


def registration_conflicts(run, tcp):
    cfg = (run / "client.yml").read_text(encoding="ascii")
    forbidden = port(socket.SOCK_STREAM)
    if forbidden == tcp:
        forbidden = port(socket.SOCK_STREAM)
    bad = run / "forbidden.yml"
    bad.write_text(cfg.replace(f"remotePort: {tcp}", f"remotePort: {forbidden}", 1), encoding="ascii")
    blocked_log = run / "forbidden.log"
    with process("client", bad, blocked_log):
        await_log(blocked_log, " close=FORBIDDEN")
        port_is_free(tcp)
    if TRANSPORT == "quic":
        cfg = cfg.replace("  udpIdleMillis: 700", "  udpIdleMillis: 700\n  datagram: false")
        unsupported = run / "unsupported.yml"
        unsupported.write_text(cfg, encoding="ascii")
        log = run / "unsupported.log"
        with process("client", unsupported, log):
            await_log(log, " close=UNSUPPORTED")
            port_is_free(tcp)
        print("PASS forbidden port and missing DATAGRAM capability reject the entire batch", flush=True)
    else:
        print("PASS forbidden port rejects the entire batch (TCP mux DATAGRAM always available)", flush=True)



def tcp_capacity_and_refusal(run, local_good):
    constrained = run / "capacity"
    constrained.mkdir()
    for name in ("identity.p12", "public.pem"):
        shutil.copyfile(run / name, constrained / name)
    tcp, refused = [port(socket.SOCK_STREAM) for _ in range(2)]
    udp = udp_port(tcp, refused)
    if len({tcp, udp, refused}) != 3:
        raise AssertionError("fixture ports overlap")
    write_config(constrained, quic_port(tcp, udp), tcp, udp, local_good, port(socket.SOCK_DGRAM))
    server_cfg = constrained / "server.yml"
    client_cfg = constrained / "client.yml"
    client_yaml = client_cfg.read_text(encoding="ascii")
    bad = port(socket.SOCK_STREAM)
    client_cfg.write_text(client_yaml.replace("limits:", f"""  - id: offline
    protocol: tcp
    remotePort: {refused}
    localAddress: {HOST}:{bad}
limits:
  tcp: 1"""), encoding="ascii")
    server_yaml = server_cfg.read_text(encoding="ascii")
    server_cfg.write_text(server_yaml.replace(f"ports: [{tcp}, {udp}]", f"ports: [{tcp}, {udp}, {refused}]"),
                          encoding="ascii")
    server_log, client_log = constrained / "server.log", constrained / "client.log"
    with process("server", server_cfg, server_log):
        await_log(server_log, "server=LISTENING")
        with process("client", client_cfg, client_log):
            await_log(client_log, "client=office state=READY session=")
            with socket.create_connection((HOST, tcp), timeout=5) as first:
                assert read_size(first, 7) == b"welcome"
                with socket.create_connection((HOST, tcp), timeout=5):
                    await_log(server_log, "peer.open.error.CAPACITY=1")
                first.sendall(b"capacity proof")
                first.shutdown(socket.SHUT_WR)
                assert read_all(first) == hashlib.sha256(b"capacity proof").digest()
            await_log(client_log, "active.tcp=0")
            with socket.create_connection((HOST, refused), timeout=5):
                await_log(server_log, "peer.open.error.CONNECT_FAILED=1")
            tcp_call(tcp, b"capacity returned")
    print("PASS client TCP pool full, configured local refusal and subsequent successful streams", flush=True)


def tcp_call(remote, payload):
    with socket.create_connection((HOST, remote), timeout=8) as client:
        assert read_size(client, 7) == b"welcome"
        client.sendall(payload)
        client.shutdown(socket.SHUT_WR)
        received = read_all(client)
        assert received == hashlib.sha256(payload).digest(), received


def main():
    run = Path(tempfile.mkdtemp(prefix="e2e-", dir=TMP))
    print(f"Artifacts: {run}", flush=True)
    setup_identity(run)
    with OriginServer((HOST, 0), Echo) as tcp_origin, \
         socketserver.ThreadingUDPServer((HOST, 0), UdpEcho) as udp_origin, \
         pressure.Fixture() as pressure_origin, \
         OriginHttpServer((HOST, 0), Web) as http_origin, \
         concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        udp_origin.daemon_threads = True
        pool.submit(tcp_origin.serve_forever)
        pool.submit(udp_origin.serve_forever)
        pool.submit(pressure_origin.serve_forever)
        pool.submit(http_origin.serve_forever)
        try:
            tcp = dual_port(tcp_origin.server_address[1], udp_origin.server_address[1])
            quic = quic_port(tcp)
            udp = tcp
            write_config(run, quic, tcp, udp, tcp_origin.server_address[1], udp_origin.server_address[1])
            server_log, client_log = run / "server.log", run / "client.log"
            with process("server", run / "server.yml", server_log) as server:
                await_log(server_log, "server=LISTENING")
                registration_faults(run, tcp, udp)
                registration_conflicts(run, tcp)
                with process("client", run / "client.yml", client_log):
                    await_log(client_log, "client=office state=READY session=")
                    duplicate_log = run / "duplicate.log"
                    with process("client", run / "client.yml", duplicate_log):
                        await_log(duplicate_log, " close=SESSION_BUSY")
                        tcp_call(tcp, b"first login still owns this port")
                    print("PASS duplicate clientId preserves the owning session")
                    futures = [pool.submit(tcp_call, tcp, secrets.token_bytes(1024 * (500 + i))) for i in range(2)]
                    for future in futures:
                        future.result()
                    print("PASS TCP concurrent, unsolicited welcome, upload half-close and digest")
                    with socket.socket(type=socket.SOCK_DGRAM) as one, socket.socket(type=socket.SOCK_DGRAM) as two:
                        one.settimeout(5)
                        two.settimeout(5)
                        one.sendto(b"one", (HOST, udp))
                        two.sendto(b"two", (HOST, udp))
                        assert two.recvfrom(4096)[0] == b"two"
                        assert one.recvfrom(4096)[0] == b"one"
                        print("PASS UDP two visitors and same numeric port as TCP")
                        one.sendto(b"", (HOST, udp))
                        assert one.recvfrom(4096)[0] == b""
                        print("PASS empty UDP datagram")
                        one.sendto(b"x" * 2000, (HOST, udp))
                        await_log(server_log, "udp.drop.oversize=")
                        time.sleep(0.8)
                        one.sendto(b"reopened", (HOST, udp))
                        assert one.recvfrom(4096)[0] == b"reopened"
                        print("PASS oversize accounting and fresh UDP association after expiry")
                        server.kill()
                        server.wait(timeout=5)
                        await_log(client_log, "state=BACKOFF")
                        with process("server", run / "server.yml", run / "restarted.log"):
                            await_log(client_log, "client=office state=READY session=", count=2)
                            tcp_call(tcp, b"new session")
                            print("PASS server process loss, re-authentication and port rebind")
            web_run(run, http_origin.server_address[1], pool)
            tcp_capacity_and_refusal(run, tcp_origin.server_address[1])
            multi_connection(run, tcp_origin.server_address[1], udp_origin.server_address[1])
            multi_server_parallel(run, tcp_origin.server_address[1], udp_origin.server_address[1])
            multi_owner_exit(run, tcp_origin.server_address[1], udp_origin.server_address[1])
            panel_run(run, tcp_origin.server_address[1], udp_origin.server_address[1])
            stress_port = dual_port(pressure_origin.server_address[1], udp_origin.server_address[1])
            quic_stress = quic_port(stress_port)
            stress = run / "pressure"
            stress.mkdir()
            for name in ("identity.p12", "public.pem"):
                shutil.copyfile(run / name, stress / name)
            write_config(stress, quic_stress, stress_port, stress_port,
                         pressure_origin.server_address[1], udp_origin.server_address[1])
            stress_server = stress / "server.log"
            stress_client = stress / "client.log"
            with process("server", stress / "server.yml", stress_server) as stress_server_proc:
                await_log(stress_server, "server=LISTENING")
                with process("client", stress / "client.yml", stress_client) as stress_client_proc:
                    await_log(stress_client, "client=office state=READY session=")
                    pressure.run(pressure_origin, stress_port, stress_server, stress_client,
                                 (stress_server_proc.pid, stress_client_proc.pid),
                                 isolated=TRANSPORT == "quic")
            if TRANSPORT == "quic":
                blocked = run / "udp-pressure"
                blocked.mkdir()
                for name in ("identity.p12", "public.pem"):
                    shutil.copyfile(run / name, blocked / name)
                public = dual_port(tcp_origin.server_address[1], udp_origin.server_address[1])
                relay_port = quic_port(public)
                with Link(relay_port) as link:
                    write_config(blocked, relay_port, public, public,
                                 tcp_origin.server_address[1], udp_origin.server_address[1])
                    client_cfg = blocked / "client.yml"
                    yaml = client_cfg.read_text(encoding="ascii")
                    yaml = yaml.replace(f"endpoint: {HOST}:{relay_port}", f"endpoint: {HOST}:{link.endpoint}")
                    yaml = yaml.replace("udpIdleMillis: 700", "udpIdleMillis: 5000")
                    client_cfg.write_text(yaml, encoding="ascii")
                    server_cfg = blocked / "server.yml"
                    yaml = server_cfg.read_text(encoding="ascii")
                    server_cfg.write_text(yaml.replace("udpIdleMillis: 700", "udpIdleMillis: 5000"), encoding="ascii")
                    udp_server_log = blocked / "server.log"
                    udp_client_log = blocked / "client.log"
                    with process("server", server_cfg, udp_server_log):
                        await_log(udp_server_log, "server=LISTENING")
                        with process("client", client_cfg, udp_client_log):
                            await_log(udp_client_log, "client=office state=READY session=")
                            run_udp_pressure(link, public, udp_server_log, await_log)
                            link.block_to_client.set()
                            try:
                                await_log(udp_client_log, " close=heartbeat_timeout")
                            finally:
                                link.block_to_client.clear()
                            await_log(udp_client_log, "client=office state=READY session=", count=2)
                            tcp_call(public, b"after network interruption")
                            print("PASS QUIC link interruption, heartbeat timeout and fresh session", flush=True)
            tests = ("IntegrationTest", "LifecycleTest") if TRANSPORT == "quic" else ("LifecycleTest",)
            for test in tests:
                subprocess.run(JAVA[:-1] + [f"tunnel.quic.{test}", str(run / "server.yml"),
                                            str(run / "client.yml")], cwd=ROOT, env=ENV, check=True, timeout=30)
        finally:
            tcp_origin.shutdown()
            udp_origin.shutdown()
            pressure_origin.shutdown()
            http_origin.shutdown()


if __name__ == "__main__":
    main()

