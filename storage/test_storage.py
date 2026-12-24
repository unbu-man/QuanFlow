"""All tests run in private temporary directories with real HTTP servers."""
import unittest
from unittest.mock import patch

from storage.demo import Lab
from storage.manager import Storage, Unavailable
from storage.chunks import choose_nodes


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.lab = Lab()
        self.lab.__enter__()
        self.addCleanup(self.lab.__exit__)
        self.store = self.lab.store
        self.src = self.lab.root / "data.bin"
        self.dst = self.lab.root / "download"
        self.src.write_bytes(b"ABCDEFGHIJ")
        self.record = self.store.put(self.src, 4)

    def test_layout(self):
        parts = self.record["chunks"]
        self.assertEqual([p["nodes"] for p in parts],
                         [["A", "B"], ["B", "C"], ["C", "A"]])
        self.assertEqual([p["size"] for p in parts], [4, 4, 2])
        self.assertEqual(choose_nodes(3), ["A", "B"])

    def test_stopped_node_and_repeated_repair(self):
        self.lab.stop("B")
        self.store.get(self.src.name, self.dst)
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())
        self.assertEqual(self.store.repair(), (2, []))
        self.assertEqual(self.store.repair(), (0, []))
        for part in self.store.load()[self.src.name]["chunks"]:
            self.assertEqual(set(part["nodes"]), {"A", "C"})

    def test_corruption(self):
        first = self.record["chunks"][0]
        # Only the test harness directly alters a replica, to simulate disk damage.
        (self.lab.root / "A" / first["id"]).write_bytes(b"XBCD")
        self.store.get(self.src.name, self.dst)
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())
        self.assertEqual(self.store.repair(), (1, []))
        self.assertEqual(self.store.repair(), (0, []))

    def test_both_copies_unavailable(self):
        self.lab.stop("B")
        self.lab.stop("C")
        with self.assertRaisesRegex(Unavailable, "chunk 1"):
            self.store.get(self.src.name, self.dst)
        self.assertFalse(self.dst.exists())
        copies, problems = self.store.repair()
        self.assertEqual(copies, 0)
        self.assertTrue(any("chunk 1: no readable replica" in p for p in problems))

    def test_interrupted_replacement(self):
        self.src.write_bytes(b"another version")
        self.lab.stop("C")  # first chunk succeeds, second cannot finish
        with self.assertRaises(Unavailable):
            self.store.put(self.src, 4)
        self.assertEqual(self.record, self.store.load()[self.src.name])
        self.store.get(self.src.name, self.dst)
        self.assertEqual(self.dst.read_bytes(), b"ABCDEFGHIJ")

    def test_restart(self):
        for node in "ABC":
            self.lab.stop(node)
        for node in "ABC":
            self.lab.start(node)
        client = Storage(self.store.root, self.lab.ports)
        client.get(self.src.name, self.dst)
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())

    def test_empty_exact_and_binary(self):
        for i, data in enumerate((b"", b"12345678", bytes(range(256)))):
            source = self.lab.root / f"file-{i}"
            source.write_bytes(data)
            record = self.store.put(source, 4)
            self.assertEqual(len(record["chunks"]), len(data) // 4)
            dest = self.lab.root / f"output-{i}"
            self.store.get(source.name, dest)
            self.assertEqual(dest.read_bytes(), data)
        self.assertEqual(len(self.store.load()), 4)

    def test_existing_output_is_preserved(self):
        self.dst.write_bytes(b"do not overwrite")
        with self.assertRaises(FileExistsError):
            self.store.get(self.src.name, self.dst)
        self.assertEqual(self.dst.read_bytes(), b"do not overwrite")

    def test_failed_repair_does_not_publish_bad_location(self):
        self.lab.stop("B")
        with patch.object(self.store.net, "write", side_effect=Unavailable("disk full")):
            copies, problems = self.store.repair()
        self.assertEqual(copies, 0)
        self.assertEqual(len(problems), 2)
        self.assertEqual(self.store.load()[self.src.name], self.record)

    def test_wrong_chunk_order(self):
        files = self.store.load()
        files[self.src.name]["chunks"].reverse()
        self.store.save(files)
        with self.assertRaisesRegex(Unavailable, "final check"):
            self.store.get(self.src.name, self.dst)
        self.assertFalse(self.dst.exists())


if __name__ == "__main__":
    unittest.main()
