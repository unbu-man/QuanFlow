"""The client and the servers communicate only through HTTP on localhost."""
import time
from http.client import HTTPConnection, HTTPException

from storage.chunks import MAX_CHUNK, digest

PORTS = {"A": 8001, "B": 8002, "C": 8003}


class Unavailable(Exception):
    """This copy could not be used. Another copy may still work."""


class Network:
    def __init__(self, ports=None):
        self.ports = PORTS if ports is None else ports

    def request(self, node, path, body=None):
        conn = HTTPConnection("127.0.0.1", self.ports[node], timeout=2)
        try:
            method = "GET" if body is None else "PUT"
            conn.request(method, path, body=body)
            response = conn.getresponse()
            if response.status != 200:
                raise Unavailable(f"{node} returned HTTP {response.status}")
            return response.read(MAX_CHUNK + 1)
        except (OSError, HTTPException) as error:
            raise Unavailable(f"{node} did not respond") from error
        finally:
            conn.close()

    def alive(self, node):
        for attempt in range(3):
            try:
                return self.request(node, "/health") == node.encode()
            except Unavailable:
                if attempt < 2:
                    time.sleep(0.1)
        return False

    def write(self, node, chunk, data):
        receipt = self.request(node, "/chunks/" + chunk["id"], data)
        if receipt != chunk["sha256"].encode():
            raise Unavailable(f"{node} did not confirm the correct bytes")

    def read(self, node, chunk):
        data = self.request(node, "/chunks/" + chunk["id"])
        if len(data) != chunk["size"] or digest(data) != chunk["sha256"]:
            raise Unavailable(f"{node} returned damaged bytes")
        return data
