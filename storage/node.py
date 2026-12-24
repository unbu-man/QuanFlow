"""Run one local storage server. Only this process reads its chunk directory."""
import argparse
import re
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from storage.chunks import MAX_CHUNK, NAMES, digest
from storage.disk import atomic_file


class Node(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(5)

    def chunk_path(self):
        # Accept a single ID. Do not treat a URL as a filesystem path.
        match = re.fullmatch(r"/chunks/([a-zA-Z0-9-]{1,90})", self.path)
        if not match:
            self.send_error(404)
            return None
        return self.server.folder / match.group(1)

    def reply(self, data):
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            return self.reply(self.server.label.encode())
        path = self.chunk_path()
        if path is None:
            return
        try:
            with path.open("rb") as f:
                data = f.read(MAX_CHUNK + 1)
        except FileNotFoundError:
            return self.send_error(404)
        except OSError:
            return self.send_error(500)
        if len(data) > MAX_CHUNK:
            return self.send_error(500)
        self.reply(data)

    def do_PUT(self):
        path = self.chunk_path()
        if path is None:
            return
        try:
            length = int(self.headers.get("Content-Length", "-1"))
        except ValueError:
            return self.send_error(400)
        if not 1 <= length <= MAX_CHUNK:
            return self.send_error(413)
        data = self.rfile.read(length)
        if len(data) != length:
            return self.send_error(400)
        try:
            with atomic_file(path) as f:
                f.write(data)
        except OSError:
            return self.send_error(500)
        self.reply(digest(data).encode())

    def log_message(self, *args):
        pass  # client.py --trace shows reads without noisy access logs


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("name", choices=NAMES)
    parser.add_argument("port", type=int)
    parser.add_argument("--root", type=Path, default=Path(".qf"))
    args = parser.parse_args()
    with HTTPServer(("127.0.0.1", args.port), Node) as server:
        server.label = args.name
        server.folder = args.root / args.name
        server.folder.mkdir(parents=True, exist_ok=True)
        print(f"{args.name} ready on 127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
