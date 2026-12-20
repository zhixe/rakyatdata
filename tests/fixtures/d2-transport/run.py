"""Run the disposable TLS probe against a locally generated CA and loopback server."""
import http.server
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import time


class Handler(http.server.BaseHTTPRequestHandler):
    """Serve bounded synthetic response cases; no external network access."""

    def do_GET(self):
        redirects = {
            "/redirect": "/ok",
            "/deadline-redirect": "/deadline-next",
            "/deadline-next": "/deadline-drip",
        }
        if self.path in redirects:
            if self.path != "/redirect":
                time.sleep(0.7)
            self.send_response(302)
            self.send_header("Location", redirects[self.path])
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        bodies = {
            "/ok": (b"data", 4),
            "/oversized": (b"x" * 16, 16),
            "/truncated": (b"xx", 4),
            "/slow": (b"data", 4),
            "/deadline-drip": (b"abcdefg", 7),
        }
        if self.path not in bodies:
            self.send_error(404)
            return
        body, length = bodies[self.path]
        self.send_response(200)
        self.send_header("Content-Length", str(length))
        self.end_headers()
        if self.path == "/slow":
            time.sleep(3)
        try:
            if self.path == "/deadline-drip":
                for index, byte in enumerate(body):
                    if index:
                        time.sleep(0.4)
                    self.wfile.write(bytes([byte]))
                    self.wfile.flush()
            else:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ssl.SSLError):
            pass


def openssl(*args, cwd):
    """Generate throwaway fixture keys; never retain them in the repository."""
    subprocess.run(["openssl", *args], cwd=cwd, check=True, timeout=30,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in {"1.95.0", "1.100.1"}:
        raise SystemExit("expected exact Rust toolchain")
    manifest = Path(__file__).resolve().parent / "Cargo.toml"
    with tempfile.TemporaryDirectory(prefix="rakyatdata-d2-") as raw:
        work = Path(raw)
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", "/CN=RakyatData fixture CA", "-addext",
                "basicConstraints=critical,CA:TRUE", "-keyout", "ca.key",
                "-out", "ca.pem", cwd=work)
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", "/CN=Unrelated fixture CA", "-addext",
                "basicConstraints=critical,CA:TRUE", "-keyout", "other.key",
                "-out", "other.pem", cwd=work)
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes",
                "-subj", "/CN=fixture.example.test", "-keyout", "leaf.key",
                "-out", "leaf.csr", cwd=work)
        (work / "leaf.ext").write_text(
            "basicConstraints=critical,CA:FALSE\n"
            "subjectAltName=DNS:fixture.example.test\n"
            "extendedKeyUsage=serverAuth\n", encoding="ascii")
        openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem",
                "-CAkey", "ca.key", "-CAcreateserial", "-days", "1",
                "-extfile", "leaf.ext", "-out", "leaf.pem", cwd=work)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(work / "leaf.pem", work / "leaf.key")
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            server.socket = context.wrap_socket(server.socket, server_side=True)
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                # A broken ambient proxy must not change the direct connection.
                env = dict(os.environ, HTTPS_PROXY="http://127.0.0.1:1",
                           https_proxy="http://127.0.0.1:1", NO_PROXY="", no_proxy="")
                subprocess.run(
                    ["cargo", "+" + sys.argv[1], "run", "--locked", "--offline",
                     "--manifest-path", str(manifest), "--",
                     str(server.server_port), str(work / "ca.pem"), str(work / "other.pem")],
                    env=env, check=True, timeout=240)
            finally:
                server.shutdown()
                worker.join(timeout=5)


if __name__ == "__main__":
    main()
