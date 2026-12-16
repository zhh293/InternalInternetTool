"""T10 全链路面板检查：HTTP/SSE、快照字段、脱敏与并发轮询。"""

import concurrent.futures
import http.client
import json
import socket
import time
from pathlib import Path

HOST = "127.0.0.1"
ROOT = Path(__file__).resolve().parent.parent


class Headers(dict):
    """JDK HttpServer normalizes header names to ``Content-type``; compare case-insensitively."""

    def get(self, name, default=None):
        for key, value in self.items():
            if key.lower() == name.lower():
                return value
        return default

    def __contains__(self, name):
        return self.get(name) is not None


def request(port, path, token=None, method="GET", headers=None):
    connection = http.client.HTTPConnection(HOST, port, timeout=5)
    merged = dict(headers or {})
    if token:
        merged["X-Panel-Token"] = token
    try:
        connection.request(method, path, headers=merged)
        response = connection.getresponse()
        return response.status, Headers(response.getheaders()), response.read()
    finally:
        connection.close()


def get_json(port, path, token, use_query=True):
    suffix = f"{path}{'&' if '?' in path else '?'}token={token}" if use_query else path
    status, headers, body = request(port, suffix)
    assert status == 200, (status, body[:200])
    return json.loads(body), headers, body


def check_common(port, token, role, secret):
    status, _, body = request(port, "/api/snapshot")
    assert status == 401, f"{role} panel must require token, got {status}"
    status, _, _ = request(port, "/api/snapshot", token, method="POST")
    assert status == 405, f"{role} panel POST must be 405, got {status}"
    status, _, body = request(port, f"/api/missing?token={token}")
    assert status == 404 and b"not_found" in body

    status, headers, page = request(port, f"/?token={token}")
    assert status == 200 and b"Port Tunnel" in page and b"Observatory" in page
    assert headers.get("Content-Type", "").startswith("text/html")
    assert headers.get("X-Frame-Options") == "DENY"
    assert "Content-Security-Policy" in headers

    status, headers, script = request(port, f"/app.js?token={token}")
    assert status == 200 and b"EventSource" in script and b"visibleSamples" in script
    etag = headers.get("ETag")
    assert etag
    status, _, cached = request(port, f"/app.js?token={token}", headers={"If-None-Match": etag})
    assert status == 304 and cached == b""

    status, headers, gz = request(port, f"/app.js?token={token}", headers={"Accept-Encoding": "gzip"})
    assert status == 200 and headers.get("Content-Encoding") == "gzip" and len(gz) > 0

    health, _, _ = get_json(port, "/api/health", token)
    assert health["status"] == "ok" and health["role"] == role

    snapshot, headers, raw = get_json(port, "/api/snapshot", token)
    assert snapshot["role"] == role
    assert headers.get("Cache-Control") == "no-store"
    assert "refreshMillis" in snapshot and "metrics" in snapshot and "signals" in snapshot
    secret_bytes = secret.encode("ascii")
    assert secret_bytes not in raw, f"{role} snapshot leaks the credential"
    assert b"auth.token" not in raw and b"identity.p12" not in raw
    assert b"trustedPublicKeyFile" not in raw and b"public.pem" not in raw
    return snapshot, raw


def wait_ready(port, token, role, timeout=3.0):
    """Snapshots are served from a short-lived cache; wait until the ready log is reflected."""
    deadline = time.monotonic() + timeout
    while True:
        snapshot, _, _ = get_json(port, "/api/snapshot", token)
        if role == "client":
            links = snapshot["client"]["links"]
            ready = bool(links) and all(link["state"] == "READY" for link in links)
        else:
            sessions = snapshot["server"]["sessions"]
            bindings = snapshot["server"]["bindings"]
            ready = (bool(sessions) and all(session["state"] == "READY" for session in sessions)
                     and bool(bindings) and all(binding["published"] for binding in bindings))
        if ready or time.monotonic() >= deadline:
            return
        time.sleep(0.1)


def check_client(port, token, secret, mapping_ids, endpoint_port=0):
    wait_ready(port, token, "client")
    snapshot, raw = check_common(port, token, "client", secret)
    client = snapshot["client"]
    assert client["clientId"] == "office"
    if endpoint_port:
        assert client["endpoint"].endswith(f":{endpoint_port}")
    assert {mapping["id"] for mapping in client["mappings"]} == set(mapping_ids)
    assert all(mapping["localAddress"] for mapping in client["mappings"])
    assert len(client["links"]) >= 1
    assert all(link["state"] == "READY" for link in client["links"])
    assert client["totals"]["ready"] == len(client["links"])
    assert "credential" not in json.dumps(snapshot)
    return snapshot, raw


def check_server(port, token, secret, tcp, udp):
    wait_ready(port, token, "server")
    snapshot, raw = check_common(port, token, "server", secret)
    server = snapshot["server"]
    assert len(server["sessions"]) >= 1
    assert all(session["clientId"] == "office" for session in server["sessions"])
    assert all(session["state"] == "READY" for session in server["sessions"])
    keys = {binding["key"] for binding in server["bindings"]}
    assert f"tcp:{tcp}" in keys and f"udp:{udp}" in keys, keys
    assert all(binding["published"] for binding in server["bindings"])
    office = next(rule for rule in server["permissions"] if rule["clientId"] == "office")
    assert set(office["protocols"]) == {"tcp", "udp"}
    assert office["ports"]
    assert "credential" not in json.dumps(snapshot)
    return snapshot, raw


def check_sse(port, token):
    connection = http.client.HTTPConnection(HOST, port, timeout=6)
    try:
        connection.request("GET", f"/api/events?token={token}")
        response = connection.getresponse()
        assert response.status == 200
        assert response.getheader("Content-Type", "").startswith("text/event-stream")
        hello = snapshots = 0
        deadline = time.time() + 6
        while time.time() < deadline and (hello == 0 or snapshots < 2):
            line = response.readline()
            if not line:
                break
            if line.startswith(b"event: hello"):
                hello += 1
            elif line.startswith(b"event: snapshot"):
                snapshots += 1
        assert hello >= 1 and snapshots >= 2, (hello, snapshots)
    finally:
        connection.close()


def soak(server_port, client_port, token, seconds, keepalive=None):
    ports = (server_port, client_port, server_port, client_port)
    failures = []

    def poll_loop(index):
        deadline = time.time() + seconds
        count = 0
        while time.time() < deadline:
            port = ports[(index + count) % len(ports)]
            try:
                status, _, _ = request(port, f"/api/snapshot?token={token}")
                assert status == 200, status
            except Exception as error:  # noqa: BLE001
                failures.append(repr(error))
                return
            count += 1
            time.sleep(0.1)
        return count

    def stream_loop(port):
        deadline = time.time() + seconds
        events = 0
        connection = http.client.HTTPConnection(HOST, port, timeout=6)
        try:
            connection.request("GET", f"/api/events?token={token}")
            response = connection.getresponse()
            assert response.status == 200
            while time.time() < deadline:
                line = response.readline()
                if not line:
                    break
                if line.startswith(b"event: snapshot"):
                    events += 1
        finally:
            connection.close()
        return events

    with concurrent.futures.ThreadPoolExecutor(max_workers=23) as pool:
        futures = [pool.submit(poll_loop, index) for index in range(20)]
        futures += [pool.submit(stream_loop, server_port), pool.submit(stream_loop, client_port)]
        traffic = 0
        if keepalive is not None:
            deadline = time.time() + seconds
            while time.time() < deadline:
                keepalive()
                traffic += 1
                time.sleep(0.25)
        results = [future.result() for future in futures]
    assert not failures, failures[:3]
    assert all(result and result > 0 for result in results)
    return traffic, results


def verify(server_port, client_port, token, transport, tcp, udp, secret,
           mapping_ids=("website", "dns"), endpoint_port=0, save=False):
    client, client_raw = check_client(client_port, token, secret, mapping_ids, endpoint_port)
    server, server_raw = check_server(server_port, token, secret, tcp, udp)
    assert client["transport"].lower() == transport
    assert server["transport"].lower() == transport
    check_sse(client_port, token)
    check_sse(server_port, token)
    if save:
        evidence = ROOT / "evidence"
        (evidence / "panel-client-sample.json").write_bytes(client_raw)
        (evidence / "panel-server-sample.json").write_bytes(server_raw)
    print(f"PASS panel HTTP/SSE, snapshot schema and redaction ({transport})", flush=True)
    return client, server
