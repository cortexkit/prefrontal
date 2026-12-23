"""Loopback-only authenticated smart Git HTTPS endpoint for scratch-repo tests."""
import base64
import http.server
import os
import pathlib
import ssl
import subprocess
import sys
import urllib.parse

root, cert, key = map(pathlib.Path, sys.argv[1:])
root = root.resolve()
assert (root / "remote.git").is_dir()


class GitHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def serve_git(self):
        url = urllib.parse.urlsplit(self.path)
        assert url.path.startswith("/remote.git/") and ".." not in url.path
        if self.headers.get("Authorization") != "Basic " + base64.b64encode(b"test:secret").decode():
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="scratch Git"')
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        env = os.environ.copy()
        env.update(
            GIT_PROJECT_ROOT=str(root),
            GIT_HTTP_EXPORT_ALL="1",
            PATH_INFO=url.path,
            QUERY_STRING=url.query,
            REQUEST_METHOD=self.command,
            CONTENT_TYPE=self.headers.get("Content-Type", ""),
            CONTENT_LENGTH=str(len(body)),
            REMOTE_USER="test",
        )
        result = subprocess.run(["git", "http-backend"], input=body, env=env, capture_output=True, check=True)
        headers, payload = result.stdout.split(b"\r\n\r\n", 1)
        parsed = [line.decode().split(":", 1) for line in headers.split(b"\r\n")]
        status = next((int(value.split()[0]) for name, value in parsed if name == "Status"), 200)
        self.send_response(status)
        for name, value in parsed:
            if name != "Status":
                self.send_header(name, value.strip())
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = serve_git
    do_POST = serve_git


server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), GitHandler)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(cert, key)
server.socket = context.wrap_socket(server.socket, server_side=True)
print(server.server_address[1], flush=True)
server.serve_forever()
