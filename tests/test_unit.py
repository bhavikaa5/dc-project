"""
Unit tests for DFS core components.
"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dfs.common.lamport_clock import LamportClock
from dfs.common.chunker import chunk_file, chunk_bytes, reassemble_chunks, compute_file_hash
from dfs.common.config import load_config


class TestLamportClock(unittest.TestCase):
    def test_initial_time(self):
        clock = LamportClock("test")
        self.assertEqual(clock.time, 0)

    def test_tick(self):
        clock = LamportClock("test")
        t1 = clock.tick()
        t2 = clock.tick()
        self.assertEqual(t1, 1)
        self.assertEqual(t2, 2)

    def test_send_event(self):
        clock = LamportClock("test")
        ts = clock.send_event()
        self.assertEqual(ts, 1)

    def test_receive_event(self):
        clock = LamportClock("test")
        clock.tick()  # time = 1
        new_time = clock.receive_event(10)
        self.assertEqual(new_time, 11)

    def test_receive_event_lower(self):
        clock = LamportClock("test")
        for _ in range(20):
            clock.tick()
        new_time = clock.receive_event(5)
        self.assertEqual(new_time, 21)

    def test_concurrent_clocks(self):
        c1 = LamportClock("node1")
        c2 = LamportClock("node2")
        ts1 = c1.send_event()
        c2.receive_event(ts1)
        ts2 = c2.send_event()
        self.assertGreater(ts2, ts1)


class TestChunker(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def test_chunk_and_reassemble(self):
        # Create test file
        test_data = b"A" * 100 + b"B" * 100 + b"C" * 50
        test_file = os.path.join(self.tmpdir, "test.bin")
        with open(test_file, "wb") as f:
            f.write(test_data)

        # Chunk with 100-byte chunks
        chunks = list(chunk_file(test_file, chunk_size=100))
        self.assertEqual(len(chunks), 3)
        self.assertEqual(chunks[0][0], 0)  # index
        self.assertEqual(len(chunks[0][1]), 100)  # data
        self.assertEqual(len(chunks[2][1]), 50)  # last chunk smaller

        # Reassemble
        output_file = os.path.join(self.tmpdir, "output.bin")
        reassemble_chunks([(idx, data) for idx, data, _ in chunks], output_file)

        with open(output_file, "rb") as f:
            result = f.read()
        self.assertEqual(result, test_data)

    def test_chunk_bytes(self):
        data = b"Hello World! " * 100
        chunks = chunk_bytes(data, chunk_size=50)
        total_size = sum(len(c[1]) for c in chunks)
        self.assertEqual(total_size, len(data))

    def test_file_hash(self):
        test_file = os.path.join(self.tmpdir, "hash_test.bin")
        with open(test_file, "wb") as f:
            f.write(b"test data for hashing")
        h = compute_file_hash(test_file)
        self.assertEqual(len(h), 64)  # SHA-256 hex digest length

    def test_empty_file(self):
        test_file = os.path.join(self.tmpdir, "empty.bin")
        with open(test_file, "wb") as f:
            pass
        chunks = list(chunk_file(test_file))
        self.assertEqual(len(chunks), 0)


class TestConfig(unittest.TestCase):
    def test_default_config(self):
        config = load_config(None)
        self.assertIn("master", config)
        self.assertIn("storage", config)
        self.assertIn("client", config)
        self.assertEqual(config["master"]["port"], 5000)

    def test_config_override(self):
        config = load_config(None)
        self.assertEqual(config["master"]["replication_factor"], 2)

    def test_env_override(self):
        os.environ["DFS_MASTER_PORT"] = "9999"
        try:
            config = load_config(None)
            self.assertEqual(config["master"]["port"], 9999)
        finally:
            del os.environ["DFS_MASTER_PORT"]


if __name__ == "__main__":
    unittest.main()
