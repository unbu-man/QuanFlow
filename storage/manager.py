"""How uploads, downloads and repairs work. The index belongs to the client."""
import fcntl
import hashlib
import json
import uuid
from contextlib import contextmanager
from pathlib import Path

from storage.chunks import NAMES, choose_nodes, digest, split
from storage.disk import atomic_file
from storage.network import Network, Unavailable


class Storage:
    def __init__(self, root=".qf", ports=None, trace=False):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.index = self.root / "index.json"
        self.net = Network(ports)
        self.trace = trace

    @contextmanager
    def writer(self):
        # Keep two local commands from publishing conflicting versions.
        with (self.root / "writer.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def load(self):
        if self.index.exists():
            return json.loads(self.index.read_text())
        return {}

    def save(self, files):
        with atomic_file(self.index) as f:
            f.write(json.dumps(files, indent=2).encode())

    def put(self, path, size=16384):
        path = Path(path)
        with self.writer():
            files = self.load()
            upload = uuid.uuid4().hex
            whole = hashlib.sha256()
            parts = []
            total = 0
            for i, data in enumerate(split(path, size)):
                part = {"id": f"{upload}-{i}", "nodes": choose_nodes(i),
                        "size": len(data), "sha256": digest(data)}
                for node in part["nodes"]:
                    self.net.write(node, part, data)
                parts.append(part)
                whole.update(data)
                total += len(data)
            # Publish only after every piece has two acknowledgements.
            files[path.name] = {"size": total, "sha256": whole.hexdigest(),
                                "chunks": parts}
            self.save(files)
            return files[path.name]

    def get(self, name, destination):
        record = self.load().get(name)
        if record is None:
            raise ValueError(f"No file named {name!r} in the index")
        whole = hashlib.sha256()
        with atomic_file(destination, replace=False) as out:
            for i, part in enumerate(record["chunks"]):
                for node in part["nodes"]:
                    try:
                        data = self.net.read(node, part)
                    except Unavailable as reason:
                        if self.trace:
                            print(f"  chunk {i}: {reason}, trying another copy")
                        continue
                    if self.trace:
                        print(f"  chunk {i}: read {len(data)} bytes from {node}")
                    out.write(data)
                    whole.update(data)
                    break
                else:
                    raise Unavailable(f"{name}, chunk {i}: no readable replica")
            if out.tell() != record["size"] or whole.hexdigest() != record["sha256"]:
                raise Unavailable(f"{name}: restored file failed its final check")

    def repair(self):
        """Verify both active copies. Restore any missing one from good bytes."""
        with self.writer():
            files = self.load()
            alive = [n for n in NAMES if self.net.alive(n)]
            copies = 0
            problems = []
            for name, record in files.items():
                for i, part in enumerate(record["chunks"]):
                    good = []
                    for node in part["nodes"]:
                        if node not in alive:
                            continue
                        try:
                            data = self.net.read(node, part)
                            good.append(node)
                        except Unavailable:
                            continue
                    if not good:
                        problems.append(f"{name}, chunk {i}: no readable replica")
                        continue
                    if len(good) == 2:
                        continue
                    # Prefer a new node. If needed, replace a damaged copy in place.
                    for node in sorted(alive, key=lambda n: n in part["nodes"]):
                        if node in good:
                            continue
                        try:
                            self.net.write(node, part, data)
                            self.net.read(node, part)  # verifies the new replica
                        except Unavailable:
                            continue
                        if self.trace:
                            print(f"  {name} chunk {i}: copied {good[0]} -> {node}")
                        part["nodes"] = [good[0], node]
                        copies += 1
                        break
                    else:
                        problems.append(f"{name}, chunk {i}: only one good copy")
            if copies:
                self.save(files)
            return copies, problems
