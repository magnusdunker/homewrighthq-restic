#!/usr/bin/env python3
"""End to end: plays HomewrightHQ against the plugin binary, with the real
`restic` program as a client.

1. Sets up a REST server entry and lets `restic` init, back up, list, check
   and forget against it, also in append-only mode.
2. Sets up a repository entry pointing at that server and sends a backup
   through backup/upload, list, download and delete, as HomewrightHQ's
   backup page does.

Usage: e2e.py <plugin binary>   (needs `restic` on PATH)
"""

import base64
import hashlib
import json
import os
import queue
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

PLUGIN = os.path.abspath(sys.argv[1])
WORK = tempfile.mkdtemp(prefix="restic-e2e-")
DATA = os.path.join(WORK, "data")
os.makedirs(DATA)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Plugin:
    """The HomewrightHQ side of the protocol."""

    def __init__(self):
        env = {"PATH": os.environ.get("PATH", ""), "HOMEWRIGHT_DATA_DIR": DATA, "HOME": DATA, "HOMEWRIGHT_PLUGIN_API": "1"}
        self.p = subprocess.Popen([PLUGIN], cwd=WORK, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        self.next = 0
        self.replies = {}
        self.calls = []  # (method, params) the plugin sent
        self.progress = []
        self.lock = threading.Lock()
        threading.Thread(target=self.read, daemon=True).start()

    def send(self, msg):
        with self.lock:
            self.p.stdin.write(json.dumps(msg) + "\n")
            self.p.stdin.flush()

    def read(self):
        for line in self.p.stdout:
            msg = json.loads(line)
            if "method" in msg:
                m, params = msg["method"], msg.get("params")
                if m == "backup/progress":
                    self.progress.append(params)
                    continue
                self.calls.append((m, params))
                result = None
                if m == "device/register":
                    result = {"id": "dev1"}
                elif m == "entity/add":
                    result = {"entity_id": "sensor." + params["entity"]["unique_id"].replace("-", "_")}
                elif m == "backup/register_agent":
                    result = {"agent_id": "restic." + params["entry_id"]}
                if msg.get("id") is not None:
                    self.send({"jsonrpc": "2.0", "id": msg["id"], "result": result})
            else:
                q = self.replies.pop(msg["id"], None)
                if q:
                    q.put(msg)

    def request(self, method, params, timeout=120):
        self.next += 1
        q = queue.Queue()
        self.replies[self.next] = q
        self.send({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params})
        msg = q.get(timeout=timeout)
        if "error" in msg:
            raise RuntimeError(f"{method}: {msg['error']}")
        return msg["result"]

    def flow(self, steps):
        """Runs a config flow through `steps` (step_id, input); returns the last result."""
        r = self.request("config_flow", {"flow": {"flow_id": "f", "source": "user", "data": {}}, "step": "user", "input": None})
        for step, inp in steps:
            assert r["result"]["type"] == "form" and r["result"]["step_id"] == step, r
            r = self.request("config_flow", {"flow": {"flow_id": "f", "source": "user", "data": {}}, "step": step, "input": inp})
        return r

    def stop(self):
        self.send({"jsonrpc": "2.0", "method": "shutdown"})
        self.p.wait(timeout=10)


def restic(repo, password, *args, check=True):
    env = dict(os.environ, RESTIC_PASSWORD=password, RESTIC_CACHE_DIR=os.path.join(WORK, "restic-cache"))
    r = subprocess.run(["restic", "-r", repo, "--no-lock" if args[0] in ("snapshots",) else "--quiet", *args], env=env, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"restic {args}: {r.stderr}")
    return r


def main():
    plug = Plugin()
    plug.request("initialize", {"api_version": 1, "domain": "restic", "data_dir": DATA, "language": "en"})

    # --- the server -------------------------------------------------------
    port = free_port()
    r = plug.flow([("user", {"kind": "server"}), ("server", {"port": port, "username": "alice", "password": "short", "append_only": False})])
    assert r["result"]["errors"] == {"password": "password_short"}, r
    r = plug.request("config_flow", {"flow": {"flow_id": "f", "source": "user", "data": {}}, "step": "server",
                                     "input": {"port": port, "username": "alice", "password": "correct horse", "append_only": False}})
    assert r["result"]["type"] == "create_entry", r
    server_entry = {"entry_id": "S1", "title": r["result"]["title"], "data": r["result"]["data"], "options": {}}
    plug.request("setup_entry", {"entry": server_entry})
    base = f"rest:http://alice:correct%20horse@127.0.0.1:{port}"

    # wrong credentials are refused
    req = urllib.request.Request(f"http://127.0.0.1:{port}/x/config", headers={"Authorization": "Basic " + base64.b64encode(b"alice:nope").decode()})
    try:
        urllib.request.urlopen(req)
        raise AssertionError("no auth error")
    except urllib.error.HTTPError as e:
        assert e.code == 401, e.code

    src = os.path.join(WORK, "src")
    os.makedirs(src)
    for i in range(20):
        with open(os.path.join(src, f"f{i}.bin"), "wb") as f:
            f.write(os.urandom(200_000) if i % 2 else (b"same content " * 20_000))
    laptop = f"{base}/laptop"
    restic(laptop, "repo-pw", "init")
    restic(laptop, "repo-pw", "backup", src)
    restic(laptop, "repo-pw", "backup", src)
    snaps = json.loads(restic(laptop, "repo-pw", "snapshots", "--json").stdout)
    assert len(snaps) == 2, snaps
    restic(laptop, "repo-pw", "check", "--read-data")
    out = os.path.join(WORK, "restored")
    restic(laptop, "repo-pw", "restore", "latest", "--target", out)
    restored = os.path.join(out, src.lstrip("/"))
    for i in range(20):
        with open(os.path.join(src, f"f{i}.bin"), "rb") as a, open(os.path.join(restored, f"f{i}.bin"), "rb") as b:
            assert a.read() == b.read()
    restic(laptop, "repo-pw", "forget", snaps[0]["id"], "--prune")
    assert os.path.isdir(os.path.join(DATA, "no_backup", "rest", "laptop", "data"))
    print("server: init, backup, check, restore, forget and prune work")

    # append-only: backups yes, forget no
    plug.request("unload_entry", {"entry_id": "S1"})
    server_entry["options"] = {"username": "alice", "password": "correct horse", "append_only": True}
    plug.request("setup_entry", {"entry": server_entry})
    restic(laptop, "repo-pw", "backup", src)
    snaps = json.loads(restic(laptop, "repo-pw", "snapshots", "--json").stdout)
    restic(laptop, "repo-pw", "forget", snaps[0]["id"], check=False)
    after = json.loads(restic(laptop, "repo-pw", "snapshots", "--json").stdout)
    assert len(after) == len(snaps), f"forget removed a snapshot in append-only mode: {len(snaps)} -> {len(after)}"
    req = urllib.request.Request(f"http://127.0.0.1:{port}/laptop/snapshots/{snaps[0]['id']}", method="DELETE",
                                 headers={"Authorization": "Basic " + base64.b64encode(b"alice:correct horse").decode()})
    try:
        urllib.request.urlopen(req)
        raise AssertionError("DELETE worked in append-only mode")
    except urllib.error.HTTPError as e:
        assert e.code == 403, e.code
    print("server: append-only refuses forget")

    # --- a repository as a backup location -------------------------------
    hw = f"{base}/homewright"
    r = plug.flow([("user", {"kind": "repository"}), ("repository", {"repository": hw, "password": "hw-pw", "create": False})])
    assert r["result"]["errors"] == {"base": "not_initialized"}, r
    inp = {"repository": hw, "password": "hw-pw", "create": True}
    r = plug.request("config_flow", {"flow": {"flow_id": "f", "source": "user", "data": {}}, "step": "repository", "input": inp})
    assert r["result"]["type"] == "create_entry", r
    assert "correct horse" not in r["result"]["title"] and "correct" not in r["unique_id"], r
    repo_entry = {"entry_id": "R1", "title": r["result"]["title"], "data": r["result"]["data"], "options": {}}
    # a wrong password in the flow
    bad = dict(inp, password="nope", create=False)
    r = plug.request("config_flow", {"flow": {"flow_id": "f", "source": "user", "data": {}}, "step": "repository", "input": bad})
    assert r["result"]["errors"] == {"password": "wrong_password"}, r

    plug.request("setup_entry", {"entry": repo_entry})
    assert ("backup/register_agent", {"entry_id": "R1", "name": repo_entry["title"]}) in plug.calls, plug.calls
    assert plug.request("backup/list", {"entry_id": "R1"}) == []

    # as HomewrightHQ hands it over: transfer.tmp/<transfer id>/<backup id>.tar
    tdir = os.path.join(WORK, "transfer.tmp", "t1")
    os.makedirs(tdir)
    tar = os.path.join(tdir, "abc_123.tar")
    with open(tar, "wb") as f:
        f.write(os.urandom(3_000_000))
    manifest = {"format": 2, "backup_id": "abc_123", "name": "Test", "created_at": "2026-12-15T10:00:00Z", "version": "0.7.11",
                "protected": False, "contents": {"config": True, "history": False}, "size": os.path.getsize(tar), "sha256": ""}
    plug.request("backup/upload", {"entry_id": "R1", "transfer_id": "t1", "path": tar, "size": manifest["size"], "manifest": manifest})
    assert any(p["transfer_id"] == "t1" and p["done"] == p["total"] > 0 for p in plug.progress), plug.progress
    listed = plug.request("backup/list", {"entry_id": "R1"})
    assert listed == [manifest], listed

    # restic itself sees it as a snapshot tagged homewright
    snaps = json.loads(restic(hw, "hw-pw", "snapshots", "--json", "--tag", "homewright").stdout)
    assert len(snaps) == 1 and snaps[0]["paths"] == ["/homewright/abc_123.tar"], snaps
    files = [json.loads(l) for l in restic(hw, "hw-pw", "ls", "--json", snaps[0]["id"]).stdout.splitlines()]
    assert [f["path"] for f in files if f.get("type") == "file"] == ["/homewright/abc_123.tar"], files

    dl = os.path.join(DATA, "transfer.tmp", "t2.tar")
    os.makedirs(os.path.dirname(dl))
    plug.request("backup/download", {"entry_id": "R1", "transfer_id": "t2", "backup_id": "abc_123", "path": dl})
    assert hashlib.sha256(open(dl, "rb").read()).digest() == hashlib.sha256(open(tar, "rb").read()).digest()
    try:
        plug.request("backup/download", {"entry_id": "R1", "transfer_id": "t3", "backup_id": "missing", "path": dl + "x"})
        raise AssertionError("no error for a missing backup")
    except RuntimeError as e:
        assert "not_found" in str(e), e

    # the server behind it is still append-only: forgetting is refused, and says so
    try:
        plug.request("backup/delete", {"entry_id": "R1", "backup_id": "abc_123"})
        raise AssertionError("delete worked against an append-only server")
    except RuntimeError as e:
        assert "403" in str(e), e
    plug.request("unload_entry", {"entry_id": "S1"})
    server_entry["options"]["append_only"] = False
    plug.request("setup_entry", {"entry": server_entry})
    plug.request("backup/delete", {"entry_id": "R1", "backup_id": "abc_123"})
    assert plug.request("backup/list", {"entry_id": "R1"}) == []
    restic(hw, "hw-pw", "check")
    print("repository: upload, list, download and delete work, and restic reads it")

    diag = plug.request("diagnostics", {"entry": repo_entry})
    assert "hw-pw" not in json.dumps(diag) and "correct horse" not in json.dumps(diag), diag

    plug.request("unload_entry", {"entry_id": "R1"})
    plug.request("unload_entry", {"entry_id": "S1"})
    plug.stop()
    shutil.rmtree(WORK, ignore_errors=True)
    print("ok")


if __name__ == "__main__":
    main()
