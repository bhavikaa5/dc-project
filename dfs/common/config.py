"""
Configuration loader for the DFS system.
"""

import os
import yaml
from typing import Any


_DEFAULT_CONFIG = {
    "master": {
        "host": "0.0.0.0",
        "port": 5000,
        "heartbeat_interval": 5,
        "heartbeat_timeout": 15,
        "replication_factor": 2,
        "chunk_size": 1048576,
        "metadata_persist_path": "./data/master/metadata.json",
    },
    "storage": {
        "base_storage_path": "./data/storage",
        "port_range_start": 6000,
        "port_range_end": 6100,
        "heartbeat_interval": 3,
    },
    "client": {
        "master_host": "localhost",
        "master_port": 5000,
        "download_path": "./downloads",
        "max_retries": 3,
        "retry_delay": 2,
    },
    "web": {
        "host": "0.0.0.0",
        "port": 8080,
    },
    "logging": {
        "level": "INFO",
        "format": "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        "file": "./logs/dfs.log",
    },
}


def load_config(config_path: str | None = None) -> dict[str, Any]:
    """Load configuration from YAML file, falling back to defaults."""
    config = _deep_copy_dict(_DEFAULT_CONFIG)

    if config_path and os.path.exists(config_path):
        with open(config_path, "r") as f:
            user_config = yaml.safe_load(f) or {}
        _deep_merge(config, user_config)

    # Allow environment variable overrides
    env_overrides = {
        "DFS_MASTER_HOST": ("master", "host"),
        "DFS_MASTER_PORT": ("master", "port"),
        "DFS_REPLICATION_FACTOR": ("master", "replication_factor"),
        "DFS_CHUNK_SIZE": ("master", "chunk_size"),
        "DFS_STORAGE_PATH": ("storage", "base_storage_path"),
        "DFS_LOG_LEVEL": ("logging", "level"),
        "DFS_WEB_PORT": ("web", "port"),
    }

    for env_var, path in env_overrides.items():
        value = os.environ.get(env_var)
        if value is not None:
            section = config[path[0]]
            key = path[1]
            # Auto-convert to int if the default is int
            if isinstance(section.get(key), int):
                value = int(value)
            section[key] = value

    return config


def _deep_merge(base: dict, override: dict) -> None:
    """Recursively merge override into base."""
    for key, value in override.items():
        if key in base and isinstance(base[key], dict) and isinstance(value, dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value


def _deep_copy_dict(d: dict) -> dict:
    """Simple deep copy for nested dicts."""
    result = {}
    for k, v in d.items():
        if isinstance(v, dict):
            result[k] = _deep_copy_dict(v)
        elif isinstance(v, list):
            result[k] = v[:]
        else:
            result[k] = v
    return result
