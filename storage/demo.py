"""One-command demonstration with real HTTP servers on three free local ports."""
import argparse
import filecmp
import subprocess
import sys
import tempfile
from pathlib import Path

from storage.manager import Storage, NAMES


class Lab:
    """Only stop the processes we started. Never touch a user's running nodes."""
    def __init__(self, root=None):
        self.temp = tempfile.TemporaryDirectory() if root is None else None
        self.root = Path(self.temp.name if self.temp else root).resolve()
        self.processes = {}
        self.ports = {}
        self.store = Storage(self.root / "client", self.ports)

    def start(self, name):
        if name in self.processes:
            raise RuntimeError(f"Already started {name}")
        script = Path(__file__).with_name("node.py")
        process = subprocess.Popen(
            [sys.executable, "-m", "storage.node", name, "0", "--root", str(self.root)],
            cwd=script.resolve().parent.parent, stdout=subprocess.PIPE, text=True)
        self.processes[name] = process
        line = process.stdout.readline().strip()
        if not line:
            raise RuntimeError(f"Node {name} did not start")
        self.ports[name] = int(line.rsplit(":", 1)[1])
        if not self.store.net.alive(name):
            raise RuntimeError(f"Could not reach {name}")

    def stop(self, name):
        p = self.processes.pop(name)
        p.terminate()
        try:
            p.wait(timeout=4)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
        p.stdout.close()

    def __enter__(self):
        try:
            for name in NAMES:
                self.start(name)
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *exc):
        for name in list(self.processes):
            self.stop(name)
        if self.temp:
            self.temp.cleanup()


def demo(path, size):
    with Lab() as lab:
        store = lab.store
        print("1. Started local Python servers A, B and C.")
        record = store.put(path, size)
        parts = record["chunks"]
        store.trace = len(parts) <= 10
        print(f"2. Saved {path.name}: {record['size']:,} bytes, {len(parts)} chunks.")
        if store.trace:
            for i, part in enumerate(parts):
                print(f"  chunk {i}: {part['size']} bytes on", *part["nodes"])
        lab.stop("B")
        print("3. Stopped B. Reading through the remaining servers.")
        result = lab.root / "restored.bin"
        store.get(path.name, result)
        if not filecmp.cmp(path, result, shallow=False):
            raise RuntimeError("Byte comparison failed")
        print("PASS: restored file matches the original byte for byte.")
        expected = sum("B" in p["nodes"] for p in parts)
        copies, problems = store.repair()
        if problems or copies != expected:
            raise RuntimeError((copies, problems))
        print(f"4. Repaired {copies} copies while B was offline.")
        if store.repair() != (0, []):
            raise RuntimeError("Second repair was not clean")
        print("PASS: second repair needed zero copies.")
        lab.stop("A")
        store.get(path.name, lab.root / "from_c.bin")
        print("PASS: C alone supplied the verified file after repair.")
    print("Temporary servers stopped. Demo files removed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("file", type=Path, nargs="?")
    args = parser.parse_args()
    if args.file:
        demo(args.file, 16384)
    else:
        demo(Path(__file__).with_name("sample.txt"), 4)
