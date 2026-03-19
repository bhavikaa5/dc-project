"""
Integration test: starts master + storage nodes, performs upload/download/delete.
Run from project root: python -m pytest tests/test_integration.py -v
"""

import os
import sys
import time
import tempfile
import threading
import unittest
import shutil

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dfs.master.server import MasterServer
from dfs.storage.server import StorageNode
from dfs.client.cli import DFSClient


class TestIntegration(unittest.TestCase):
    """Full integration test with master, storage nodes, and client."""

    @classmethod
    def setUpClass(cls):
        cls.tmpdir = tempfile.mkdtemp(prefix="dfs_test_")
        cls.master_port = 15000
        cls.node_ports = [16001, 16002, 16003]

        # Create temp config (use forward slashes for YAML compatibility)
        cls.config_path = os.path.join(cls.tmpdir, "test_config.yaml")
        tmpdir_yaml = cls.tmpdir.replace("\\", "/")
        with open(cls.config_path, "w") as f:
            f.write(f"""
master:
  host: "0.0.0.0"
  port: {cls.master_port}
  heartbeat_interval: 2
  heartbeat_timeout: 10
  replication_factor: 2
  chunk_size: 1024
  metadata_persist_path: "{tmpdir_yaml}/master/metadata.json"

storage:
  base_storage_path: "{tmpdir_yaml}/storage"
  heartbeat_interval: 2

client:
  master_host: "localhost"
  master_port: {cls.master_port}
  download_path: "{tmpdir_yaml}/downloads"
  max_retries: 3
  retry_delay: 1

logging:
  level: "WARNING"
  format: "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
  file: "{tmpdir_yaml}/test.log"
""")

        # Start master
        cls.master = MasterServer(cls.config_path)
        cls.master_thread = threading.Thread(target=cls.master.start, daemon=True)
        cls.master_thread.start()
        time.sleep(1)

        # Start storage nodes
        cls.nodes = []
        for i, port in enumerate(cls.node_ports):
            node = StorageNode(f"test_node{i+1}", port, cls.config_path)
            t = threading.Thread(target=node.start, daemon=True)
            t.start()
            cls.nodes.append((node, t))
        time.sleep(2)

        # Create client
        cls.client = DFSClient(cls.config_path)

    @classmethod
    def tearDownClass(cls):
        cls.master.stop()
        for node, _ in cls.nodes:
            node.stop()
        time.sleep(1)
        shutil.rmtree(cls.tmpdir, ignore_errors=True)

    def test_01_status(self):
        """Test system status shows all nodes."""
        result = self.client.status()
        self.assertTrue(result)

    def test_02_upload_download(self):
        """Test uploading and downloading a file."""
        # Create test file
        test_file = os.path.join(self.tmpdir, "upload_test.txt")
        test_content = b"Hello Distributed World!\n" * 500
        with open(test_file, "wb") as f:
            f.write(test_content)

        # Upload
        result = self.client.upload(test_file, "test_file.txt")
        self.assertTrue(result)

        # Download
        output = os.path.join(self.tmpdir, "downloaded.txt")
        result = self.client.download("test_file.txt", output)
        self.assertTrue(result)

        # Verify content
        with open(output, "rb") as f:
            downloaded_content = f.read()
        self.assertEqual(downloaded_content, test_content)

    def test_03_list_files(self):
        """Test listing files."""
        result = self.client.list_files()
        self.assertTrue(result)

    def test_04_delete(self):
        """Test deleting a file."""
        result = self.client.delete("test_file.txt")
        self.assertTrue(result)

    def test_05_download_nonexistent(self):
        """Test downloading a file that doesn't exist."""
        result = self.client.download("nonexistent.txt")
        self.assertFalse(result)

    def test_06_large_file(self):
        """Test uploading a larger file (multi-chunk)."""
        test_file = os.path.join(self.tmpdir, "large_test.bin")
        # 5KB file with 1KB chunks = 5 chunks
        test_data = os.urandom(5120)
        with open(test_file, "wb") as f:
            f.write(test_data)

        self.assertTrue(self.client.upload(test_file, "large.bin"))

        output = os.path.join(self.tmpdir, "large_downloaded.bin")
        self.assertTrue(self.client.download("large.bin", output))

        with open(output, "rb") as f:
            result = f.read()
        self.assertEqual(result, test_data)


if __name__ == "__main__":
    unittest.main()
