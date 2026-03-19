#!/usr/bin/env python3
"""
Launcher script: starts master + 3 storage nodes in separate processes.
Usage: python scripts/start_system.py
"""

import subprocess
import sys
import time
import signal
import os

PYTHON = sys.executable
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG = os.path.join(BASE_DIR, "config", "settings.yaml")

processes = []


def start():
    os.chdir(BASE_DIR)

    # Start master
    print("Starting master server on port 5000...")
    master = subprocess.Popen(
        [PYTHON, "-m", "dfs.master.server", "-c", CONFIG],
        cwd=BASE_DIR,
    )
    processes.append(("master", master))
    time.sleep(2)

    # Start 3 storage nodes
    for i in range(1, 4):
        port = 6000 + i
        node_id = f"node{i}"
        print(f"Starting storage node '{node_id}' on port {port}...")
        node = subprocess.Popen(
            [PYTHON, "-m", "dfs.storage.server", node_id, "-p", str(port), "-c", CONFIG],
            cwd=BASE_DIR,
        )
        processes.append((node_id, node))
        time.sleep(1)

    # Start web dashboard
    print("Starting web dashboard on port 8080...")
    web = subprocess.Popen(
        [PYTHON, "-m", "dfs.web.app", "-c", CONFIG],
        cwd=BASE_DIR,
    )
    processes.append(("web", web))

    print("\n=== DFS System Running ===")
    print("Master:      localhost:5000")
    print("Node 1:      localhost:6001")
    print("Node 2:      localhost:6002")
    print("Node 3:      localhost:6003")
    print("Dashboard:   http://localhost:8080")
    print("\nCLI Usage:")
    print(f"  {PYTHON} -m dfs.client.cli upload <file>")
    print(f"  {PYTHON} -m dfs.client.cli download <file>")
    print(f"  {PYTHON} -m dfs.client.cli list")
    print(f"  {PYTHON} -m dfs.client.cli status")
    print("\nPress Ctrl+C to stop all services.")

    try:
        while True:
            # Check if any process died
            for name, proc in processes:
                if proc.poll() is not None:
                    print(f"\nWarning: {name} exited with code {proc.returncode}")
            time.sleep(5)
    except KeyboardInterrupt:
        pass


def stop():
    print("\nStopping all services...")
    for name, proc in reversed(processes):
        proc.terminate()
        try:
            proc.wait(timeout=5)
            print(f"  {name} stopped")
        except subprocess.TimeoutExpired:
            proc.kill()
            print(f"  {name} killed")


def signal_handler(sig, frame):
    stop()
    sys.exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    try:
        start()
    finally:
        stop()
