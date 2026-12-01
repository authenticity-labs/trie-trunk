"""Smoke-test the native release on its host before creating a download."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import zipfile

target = os.environ["TARGET"]
release = Path(os.environ["CARGO_TARGET_DIR"]) / target / "release"
suffix = ".exe" if os.name == "nt" else ""
binaries = {name: release / (name + suffix) for name in ("trunk", "rx", "doc")}
for path in binaries.values():
    subprocess.run([path, "--help"], check=True, stdout=subprocess.DEVNULL)

with tempfile.TemporaryDirectory() as directory:
    root = Path(directory) / "database"
    trunk = binaries["trunk"]
    subprocess.run([trunk, "install", root, "Example"], check=True)
    subprocess.run([trunk, "inspect", root], check=True)
    first = 1_700_000_000_000
    scope = "local/lab/readings/event"
    source = root.parent / "events.jsonl"
    with source.open("w", encoding="utf-8") as output:
        for ordinal in range(256):
            row = {"timestamp": first + ordinal, "status": ("open", "closed")[ordinal % 2]}
            output.write(json.dumps(row) + "\n")
    mapping = root.parent / "mapping.json"
    mapping.write_text(json.dumps({"time_field": "timestamp", "time_format": "unix_ms"}))
    try:
        subprocess.run([trunk, "ports", "import", source, "--scope", scope, "--mapping",
                        mapping, "--dir", root], check=True)
    except subprocess.CalledProcessError:
        # Preserve the stage reached in CI logs before the temporary database is removed.
        for path in sorted(root.rglob("*")):
            print(path.relative_to(root), flush=True)
        raise
    definition = root / "definitions" / "event.rx"
    subprocess.run([binaries["doc"], "--rx", definition, "--check"], check=True)
    subprocess.run([binaries["rx"], definition], check=True, stdout=subprocess.DEVNULL)
    # Reopen the database in a different process and query its indexed records.
    # The status reply means both the ownership lock and local listener are ready.
    socket = root / "node.sock"
    with subprocess.Popen(
        [trunk, "serve", "--dir", root, "--control-socket", socket, "--stdio"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    ) as server:
        try:
            server.stdin.write("status\n")
            server.stdin.flush()
            response = json.loads(server.stdout.readline())
            assert response["ok"] and response["configuration"]["name"] == "Example", response
            rows = subprocess.check_output([
                trunk, "beds", "query", "--socket", socket, "--scope", scope,
                "--from", str(first), "--to", str(first + 256), "--where", "status", "=",
                '"open"', "--select", "status", "--all", "--json",
            ], text=True, timeout=30)
            assert [json.loads(line) for line in rows.splitlines()] == [{"status": "open"}] * 128
            server.stdin.close()
            assert server.wait(timeout=15) == 0
        finally:
            if server.poll() is None:
                server.kill()

members = {path.name: path for path in binaries.values()}
members["LICENSE-trunk"] = Path("trie-trunk/LICENSE")
members["LICENSE-pill-packer"] = Path("pill-packer/LICENSE")
out = Path("dist")
out.mkdir(exist_ok=True)
if os.name == "nt":
    archive = out / f"trunk-{target}.zip"
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as bundle:
        for name, path in members.items():
            bundle.write(path, name)
else:
    archive = out / f"trunk-{target}.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        for name, path in members.items():
            bundle.add(path, arcname=name)
with archive.open("rb") as data:
    digest = hashlib.sha256(data.read()).hexdigest()
archive.with_suffix(archive.suffix + ".sha256").write_text(f"{digest}  {archive.name}\n")
