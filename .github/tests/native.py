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
    # stdio offers lifecycle commands. EOF shuts down the node.
    reply = subprocess.run(
        [trunk, "serve", "--dir", root, "--control-socket", root / "node.sock", "--stdio"],
        input="status\n", capture_output=True, text=True, check=True, timeout=30,
    )
    print(reply.stdout)
    response = json.loads(reply.stdout)
    assert response["ok"] and response["configuration"]["name"] == "Example", response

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
