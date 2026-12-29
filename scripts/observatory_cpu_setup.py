"""Explicitly fetch the pinned Apache-2.0 GGUF and MIT Windows x64 CPU server."""

import argparse
import hashlib
import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

DEFAULT_DIR = Path("D:/Downloads/observatory-cpu")
MODEL = "qwen2.5-0.5b-instruct-q4_k_m.gguf"
REVISION = "9217f5db79a29953eb74d5343926648285ec7e67"
MODEL_SHA = "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db"
SERVER_SHA = "1e39b545b983fac538987761af0f28989606d8886d16d9f82e7e79c3afeec4eb"
SERVER = "llama-b13792-bin-win-cpu-x64.zip"


def verify(path: Path, expected: str) -> None:
    with path.open("rb") as data:
        if hashlib.file_digest(data, "sha256").hexdigest() != expected:
            raise ValueError(f"Checksum mismatch: {path.name}")


def prepare(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for name, url, digest in (
        (
            MODEL,
            f"https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/{REVISION}/{MODEL}",
            MODEL_SHA,
        ),
        (
            "llama.zip",
            f"https://github.com/ggml-org/llama.cpp/releases/download/b13792/{SERVER}",
            SERVER_SHA,
        ),
    ):
        target = directory / name
        if target.exists():
            verify(target, digest)
            continue
        with tempfile.TemporaryDirectory(dir=directory) as tmp:
            part = Path(tmp) / name
            with urllib.request.urlopen(url, timeout=300) as response, part.open("xb") as out:
                shutil.copyfileobj(response, out)
            verify(part, digest)
            part.rename(target)
    if not (directory / "llama").exists():
        with tempfile.TemporaryDirectory(dir=directory) as tmp:
            unpacked = Path(tmp) / "llama"
            with zipfile.ZipFile(directory / "llama.zip") as archive:
                archive.extractall(unpacked)
            unpacked.rename(directory / "llama")
    validate_install(directory)


def validate_install(directory: Path) -> None:
    verify(directory / MODEL, MODEL_SHA)
    verify(directory / "llama.zip", SERVER_SHA)
    root = directory / "llama"
    with zipfile.ZipFile(directory / "llama.zip") as archive:
        files = {name for name in archive.namelist() if name.lower().endswith((".dll", ".exe"))}
        installed = {
            path.name for path in root.iterdir() if path.suffix.lower() in {".dll", ".exe"}
        }
        if "llama-server.exe" not in files or installed != files:
            raise ValueError("Unexpected llama.cpp installation")
        for name in files:
            with archive.open(name) as member, (root / name).open("rb") as local:
                if (
                    hashlib.sha256(member.read()).digest()
                    != hashlib.file_digest(local, "sha256").digest()
                ):
                    raise ValueError("Modified llama.cpp runtime")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cpu-dir", type=Path, default=DEFAULT_DIR)
    prepare(parser.parse_args().cpu_dir.resolve())
