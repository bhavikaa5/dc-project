"""
Flask Web Dashboard for the Distributed File Storage System.
Provides a browser-based UI for file management, versioning, system monitoring,
activity log, and admin operations.
"""

import os
import tempfile
import logging
import socket as _socket

from flask import Flask, render_template, request, jsonify, send_file

from dfs.common.config import load_config
from dfs.common.protocol import (
    send_message, recv_message,
    MSG_STATUS_REQUEST, MSG_STATUS_RESPONSE,
    MSG_LIST_REQUEST, MSG_LIST_RESPONSE,
    MSG_DELETE_REQUEST, MSG_DELETE_RESPONSE,
    MSG_DOWNLOAD_REQUEST, MSG_DOWNLOAD_RESPONSE,
    MSG_LIST_VERSIONS_REQUEST, MSG_LIST_VERSIONS_RESPONSE,
    MSG_DELETE_VERSION_REQUEST, MSG_DELETE_VERSION_RESPONSE,
    MSG_EVENTS_REQUEST, MSG_EVENTS_RESPONSE,
    MSG_ADMIN_REQUEST, MSG_ADMIN_RESPONSE,
    MSG_ERROR,
)
from dfs.common.vector_clock import VectorClock
from dfs.client.cli import DFSClient

logger = logging.getLogger(__name__)


def _master_call(host: str, port: int, clock: VectorClock,
                 message: dict, timeout: int = 10) -> dict | None:
    """Send a message to the master and return the response."""
    try:
        sock = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((host, port))
        send_message(sock, message)
        resp = recv_message(sock)
        sock.close()
        if resp:
            clock.receive_event(resp.get("vector_clock"))
        return resp
    except Exception as e:
        logger.warning("Master call failed: %s", e)
        return None


def create_app(config_path: str | None = None) -> Flask:
    config = load_config(config_path)
    wc = config.get("web", {})
    mc = config["master"]
    master_host = os.environ.get("DFS_MASTER_HOST") or mc.get("host", "localhost")
    if master_host == "0.0.0.0":
        master_host = "localhost"
    master_port = int(os.environ.get("DFS_MASTER_PORT") or mc.get("port", 5000))

    clock = VectorClock("web")
    client = DFSClient(config_path)

    app = Flask(__name__,
                template_folder=os.path.join(os.path.dirname(__file__), "templates"),
                static_folder=os.path.join(os.path.dirname(__file__), "static"))
    app.config["MAX_CONTENT_LENGTH"] = 500 * 1024 * 1024  # 500 MB

    def _call(msg: dict, timeout: int = 10) -> dict | None:
        return _master_call(master_host, master_port, clock, msg, timeout)

    # ── Pages ──────────────────────────────────────────────────

    @app.route("/")
    def index():
        return render_template("index.html")

    # ── API: System Status ─────────────────────────────────────

    @app.route("/api/status")
    def api_status():
        resp = _call({"type": MSG_STATUS_REQUEST, "vector_clock": clock.send_event()})
        if resp and "status" in resp:
            return jsonify(resp["status"])
        return jsonify({"error": "Master unavailable"}), 503

    # ── API: File List ─────────────────────────────────────────

    @app.route("/api/files")
    def api_files():
        resp = _call({"type": MSG_LIST_REQUEST, "vector_clock": clock.send_event()})
        if resp and "files" in resp:
            return jsonify(resp["files"])
        return jsonify([])

    # ── API: Upload ────────────────────────────────────────────

    @app.route("/api/upload", methods=["POST"])
    def api_upload():
        if "file" not in request.files:
            return jsonify({"error": "No file provided"}), 400
        file = request.files["file"]
        if not file.filename:
            return jsonify({"error": "Empty filename"}), 400
        remote_name = request.form.get("name", file.filename)

        tmp_dir = tempfile.mkdtemp(prefix="dfs_upload_")
        tmp_path = os.path.join(tmp_dir, file.filename)
        try:
            file.save(tmp_path)
            success = client.upload(tmp_path, remote_name)
            if success:
                return jsonify({"status": "ok", "filename": remote_name})
            return jsonify({"error": "Upload failed"}), 500
        except Exception as e:
            return jsonify({"error": str(e)}), 500
        finally:
            try:
                os.remove(tmp_path)
                os.rmdir(tmp_dir)
            except OSError:
                pass

    # ── API: Download ──────────────────────────────────────────

    @app.route("/api/download/<path:filename>")
    def api_download(filename: str):
        version_id = request.args.get("version_id")
        tmp_dir = tempfile.mkdtemp(prefix="dfs_download_")
        tmp_path = os.path.join(tmp_dir, filename)
        try:
            success = client.download(filename, tmp_path, version_id=version_id)
            if success and os.path.exists(tmp_path):
                dl_name = f"{filename}" if not version_id else f"{filename}.v{version_id[:8]}"
                return send_file(tmp_path, as_attachment=True, download_name=dl_name)
            return jsonify({"error": f"Download failed: {filename}"}), 404
        except Exception as e:
            return jsonify({"error": str(e)}), 500

    # ── API: Delete file ───────────────────────────────────────

    @app.route("/api/files/<path:filename>", methods=["DELETE"])
    def api_delete(filename: str):
        try:
            success = client.delete(filename)
            if success:
                return jsonify({"status": "ok", "filename": filename})
            return jsonify({"error": "Delete failed"}), 500
        except Exception as e:
            return jsonify({"error": str(e)}), 500

    # ── API: File Versions ─────────────────────────────────────

    @app.route("/api/files/<path:filename>/versions")
    def api_versions(filename: str):
        resp = _call({
            "type": MSG_LIST_VERSIONS_REQUEST,
            "filename": filename,
            "vector_clock": clock.send_event(),
        })
        if resp and "versions" in resp:
            return jsonify(resp["versions"])
        return jsonify([])

    @app.route("/api/files/<path:filename>/versions/<version_id>", methods=["DELETE"])
    def api_delete_version(filename: str, version_id: str):
        resp = _call({
            "type": MSG_DELETE_VERSION_REQUEST,
            "filename": filename,
            "version_id": version_id,
            "vector_clock": clock.send_event(),
        })
        if resp and resp.get("type") != MSG_ERROR:
            return jsonify({"status": "ok"})
        err = resp.get("error", "Delete version failed") if resp else "Master unavailable"
        return jsonify({"error": err}), 500

    # ── API: Activity / Event Log ──────────────────────────────

    @app.route("/api/events")
    def api_events():
        limit = int(request.args.get("limit", 50))
        resp = _call({
            "type": MSG_EVENTS_REQUEST,
            "limit": limit,
            "vector_clock": clock.send_event(),
        })
        if resp and "events" in resp:
            return jsonify(resp["events"])
        return jsonify([])

    # ── API: Admin ─────────────────────────────────────────────

    @app.route("/api/admin/replication")
    def api_admin_replication():
        resp = _call({
            "type": MSG_ADMIN_REQUEST,
            "action": "get_under_replicated",
            "vector_clock": clock.send_event(),
        })
        if resp and "under_replicated" in resp:
            return jsonify(resp["under_replicated"])
        return jsonify([])

    @app.route("/api/admin/replication/trigger", methods=["POST"])
    def api_admin_trigger_replication():
        resp = _call({
            "type": MSG_ADMIN_REQUEST,
            "action": "trigger_replication",
            "vector_clock": clock.send_event(),
        })
        if resp:
            return jsonify({"status": resp.get("status", "ok")})
        return jsonify({"error": "Master unavailable"}), 503

    @app.route("/api/admin/dead-nodes", methods=["DELETE"])
    def api_admin_remove_dead_nodes():
        resp = _call({
            "type": MSG_ADMIN_REQUEST,
            "action": "remove_dead_nodes",
            "vector_clock": clock.send_event(),
        })
        if resp:
            return jsonify({"status": "ok", "removed": resp.get("removed", [])})
        return jsonify({"error": "Master unavailable"}), 503

    @app.route("/api/admin/integrity")
    def api_admin_integrity():
        resp = _call({
            "type": MSG_ADMIN_REQUEST,
            "action": "get_integrity_stats",
            "vector_clock": clock.send_event(),
        })
        if resp and "integrity_stats" in resp:
            return jsonify(resp["integrity_stats"])
        return jsonify({})

    return app


def main():
    import argparse
    parser = argparse.ArgumentParser(description="DFS Web Dashboard")
    parser.add_argument("-c", "--config", default="config/settings.yaml")
    parser.add_argument("-p", "--port", type=int)
    parser.add_argument("--host")
    args = parser.parse_args()

    config = load_config(args.config)
    wc = config.get("web", {})
    host = args.host or wc.get("host", "0.0.0.0")
    port = args.port or wc.get("port", 8080)

    app = create_app(args.config)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logger.info("Starting DFS Web Dashboard on %s:%d", host, port)
    app.run(host=host, port=port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
