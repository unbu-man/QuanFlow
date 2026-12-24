"""The small pieces of the storage algorithm. Run this file on its own."""
from hashlib import sha256
from pathlib import Path

MAX_CHUNK = 1024 * 1024  # one MiB
NAMES = ("A", "B", "C")


def split(path, size):
    """Read one piece at a time. The last piece can be shorter."""
    if not 1 <= size <= MAX_CHUNK:
        raise ValueError(f"Use a chunk size from 1 to {MAX_CHUNK} bytes")
    with Path(path).open("rb") as source:
        while True:
            data = source.read(size)
            if not data:
                break
            yield data


def choose_nodes(i):
    """Rotate the starting node for each piece. Keep two copies."""
    return [NAMES[i % 3], NAMES[(i + 1) % 3]]


def digest(data):
    return sha256(data).hexdigest()


if __name__ == "__main__":
    for i, data in enumerate(split(Path(__file__).with_name("sample.txt"), 4)):
        print(i, data, "goes to", *choose_nodes(i))
