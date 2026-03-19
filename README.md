# Fault-Tolerant Distributed File Storage System

A production-grade distributed file storage system built with Python. Files are automatically chunked, replicated across storage nodes, and can be retrieved even when nodes fail.

## Architecture

```
         Client (CLI)
             |
       Master Server
    (Metadata Manager)
             |
    -------------------
    |        |        |
  Node1    Node2    Node3
(Storage) (Storage) (Storage)
```

**Master Server** — Manages metadata, coordinates uploads/downloads, monitors node health, triggers re-replication.

**Storage Nodes** — Store file chunks on disk, serve retrieval requests, send heartbeats.

**Client** — CLI tool for upload, download, delete, list, and status operations.

## Features

- **File Chunking** — Large files split into configurable chunks (default 1 MB)
- **Replication** — Each chunk stored on multiple nodes (configurable factor, default 2)
- **Fault Tolerance** — Automatic failure detection via heartbeats; re-replication when nodes die
- **Lamport Clocks** — Logical clock synchronization across all distributed events
- **Parallel Transfers** — Concurrent chunk upload/download with thread pools
- **Integrity Verification** — SHA-256 hashing at chunk and file level
- **Persistent Metadata** — Master state persisted to disk, survives restarts
- **Docker Support** — Full docker-compose setup for easy deployment

## Quick Start

### Prerequisites
- Python 3.10+
- pip

### Install

```bash
pip install -r requirements.txt
pip install -e .
```

### Run Locally (Single Machine)

Start the entire system (master + 3 storage nodes):

```bash
python scripts/start_system.py
```

Then in another terminal:

```bash
# Upload a file
python -m dfs.client.cli upload myfile.txt

# List files
python -m dfs.client.cli list

# Download a file
python -m dfs.client.cli download myfile.txt

# Check system status
python -m dfs.client.cli status

# Delete a file
python -m dfs.client.cli delete myfile.txt
```

### Run with Docker Compose

```bash
docker-compose up --build -d
```

This starts 1 master + 3 storage nodes. Use the client from host:

```bash
python -m dfs.client.cli --master-host localhost --master-port 5000 upload myfile.txt
```

### Run on Multiple Machines

1. **Machine A** — Start master:
   ```bash
   python -m dfs.master.server -p 5000
   ```

2. **Machine B, C, D** — Start storage nodes (set `DFS_MASTER_HOST`):
   ```bash
   DFS_MASTER_HOST=<master-ip> python -m dfs.storage.server node1 -p 6001
   ```

3. **Any machine** — Use client:
   ```bash
   python -m dfs.client.cli --master-host <master-ip> upload myfile.txt
   ```

## Configuration

Edit `config/settings.yaml` or use environment variables:

| Variable | Description | Default |
|---|---|---|
| `DFS_MASTER_HOST` | Master server bind address | `0.0.0.0` |
| `DFS_MASTER_PORT` | Master server port | `5000` |
| `DFS_REPLICATION_FACTOR` | Copies per chunk | `2` |
| `DFS_CHUNK_SIZE` | Chunk size in bytes | `1048576` |
| `DFS_STORAGE_PATH` | Base storage directory | `./data/storage` |
| `DFS_LOG_LEVEL` | Logging level | `INFO` |

## Testing

```bash
# Unit tests
python -m pytest tests/test_unit.py -v

# Integration tests (starts real servers)
python -m pytest tests/test_integration.py -v

# All tests
python -m pytest tests/ -v
```

## Project Structure

```
dc project/
├── config/
│   └── settings.yaml          # System configuration
├── dfs/
│   ├── common/
│   │   ├── chunker.py         # File chunking & reassembly
│   │   ├── config.py          # Configuration loader
│   │   ├── lamport_clock.py   # Lamport logical clock
│   │   └── protocol.py        # Wire protocol (length-prefixed JSON)
│   ├── master/
│   │   ├── metadata.py        # Metadata management & persistence
│   │   └── server.py          # Master server (coordinator)
│   ├── storage/
│   │   └── server.py          # Storage node server
│   └── client/
│       └── cli.py             # Client CLI
├── scripts/
│   └── start_system.py        # All-in-one launcher
├── tests/
│   ├── test_unit.py           # Unit tests
│   └── test_integration.py    # Integration tests
├── docker-compose.yml         # Docker deployment
├── Dockerfile
├── requirements.txt
└── setup.py
```

## Distributed Algorithms

| Algorithm | Purpose | Location |
|---|---|---|
| Lamport Clock | Event ordering across nodes | `dfs/common/lamport_clock.py` |
| Heartbeat Detection | Node failure monitoring | `dfs/master/server.py` |
| Replication | Fault tolerance via data copies | `dfs/master/server.py` |
| Re-replication | Auto-recovery when nodes fail | `dfs/master/server.py` |
