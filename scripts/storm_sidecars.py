"""Reproduce the two optional, hash-pinned STORM executables on Linux amd64."""

import argparse
import hashlib
import json
import os
import platform
import shlex
import shutil
import subprocess
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Build:
    repo: str
    revision: str
    version: str
    name: str
    package: str
    sha256: dict[str, str]
    flags: tuple[str, ...] = ()


BUILDS = (
    Build(
        "toxiproxy",
        "b8b62b6238c22ec86e944a25bdeb4bda05534011",
        "go1.27.5",
        "toxiproxy",
        "./cmd/server",
        {
            "linux": "b64b383f39c1360d2595ad957c6654bafc9d9665521e0658a9fd440a6bc55f66",
            "windows": "18c544b5c390ab489a9f1eef11c1a7e822fe87d6b277e4ece818621a03a813fa",
        },
    ),
    Build(
        "llm-d-inference-sim",
        "60ea4f3e3e0ae251e7e483d31cece6072d62e809",
        "go1.27.5",
        "storm-llmd",
        "./cmd/llm-d-inference-sim",
        {
            "linux": "17aa52632268640fd6166a44bb82e12f09fce63a848fa612b20e2488857e2a3c",
            "windows": "e722658e866e2c854f102979bb15114cc6f772c9048d50d8795176ab7baf09f7",
        },
        ("-buildvcs=false", "-overlay=storm-overlay.json", "-ldflags=-s -w"),
    ),
)


def run(cwd: Path, env: dict[str, str], *command: str) -> str:
    # Never echo proxy URLs, Go credentials or module download diagnostics.
    result = subprocess.run(command, cwd=cwd, env=env, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"{command[0]} {command[1]} failed (exit {result.returncode})")
    return result.stdout.decode().strip()


def overlay(src: Path) -> None:
    http = src / "pkg/communication/http.go"
    old = 'net.Listen("tcp4", fmt.Sprintf(":%d", c.runtime.Config().Port))'
    data = http.read_text(encoding="utf-8")
    if data.count(old) != 1:
        raise RuntimeError("llm-d listener did not match the pinned source")
    replacement = src / "storm-loopback.go.txt"
    replacement.write_text(
        data.replace(old, old.replace('":%d"', '"127.0.0.1:%d"')), encoding="utf-8"
    )
    (src / "storm-overlay.json").write_text(
        json.dumps({"Replace": {str(http): str(replacement)}}), encoding="utf-8"
    )


def toolchain(build: Build, cwd: Path, env: dict[str, str]) -> str:
    # Only use installed toolchains. GOTOOLCHAIN=local prevents automatic installation.
    settings = json.loads(
        run(
            cwd,
            env,
            "go",
            "env",
            "-json",
            "GOVERSION",
            "GOMODCACHE",
            "GOSUMDB",
            "GONOSUMDB",
            "GOFLAGS",
        )
    )
    if settings["GOSUMDB"] in ("", "off") or settings["GONOSUMDB"]:
        raise RuntimeError("module checksums must be enabled without exclusions")
    if settings["GOFLAGS"]:
        raise RuntimeError("unexpected GOFLAGS; use the documented clean build environment")
    if settings["GOVERSION"] == build.version:
        return "go"
    cached = (
        Path(settings["GOMODCACHE"])
        / "golang.org"
        / f"toolchain@v0.0.1-{build.version}.linux-amd64"
        / "bin/go"
    )
    candidate = shutil.which(build.version) or str(cached)
    if (
        not Path(candidate).is_file()
        or run(cwd, env, candidate, "env", "GOVERSION") != build.version
    ):
        raise RuntimeError(f"required installed Go toolchain: {build.version}")
    return candidate


def compile_one(build: Build, upstream: Path, temp: Path, target: str, *, dry_run: bool) -> Path:
    repo = upstream / build.repo
    env = dict(
        os.environ,
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_NO_LAZY_FETCH="1",
        GOTOOLCHAIN="local",
        GOWORK="off",
        GOPROXY="off",
        GOMAXPROCS="4",
        CGO_ENABLED="0",
        GOOS=target,
        GOARCH="amd64",
    )
    if Path(run(repo, env, "git", "rev-parse", "--show-toplevel")).resolve() != repo.resolve():
        raise RuntimeError(f"{build.repo} is not the root of a git checkout")
    revision = run(repo, env, "git", "rev-parse", "--verify", "HEAD^{commit}")
    if revision != build.revision:
        raise RuntimeError(f"{build.repo} HEAD mismatch; need {build.revision}")
    dest = temp / (build.name + (".exe" if target == "windows" else ""))
    go = toolchain(build, temp, env)
    command = [
        go,
        "build",
        *build.flags,
        "-mod=readonly",
        "-trimpath",
        "-o",
        str(dest),
        build.package,
    ]
    print(f"{build.repo} {revision} {build.version} {target}/amd64", flush=True)
    if dry_run:
        print(f"Expected SHA256 {build.sha256[target]}")
        print(shlex.join(command))
        return dest
    archive = temp / (build.repo + ".tar")
    run(repo, env, "git", "archive", "--format=tar", f"--output={archive}", revision)
    src = temp / "src" / build.repo
    src.mkdir(parents=True)
    with tarfile.open(archive) as files:
        files.extractall(src, filter="data")
    if build.repo == "llm-d-inference-sim":
        overlay(src)
    sums = (src / "go.sum").read_bytes()
    run(src, env, *command)
    run(src, env, go, "mod", "verify")
    if (src / "go.sum").read_bytes() != sums:
        raise RuntimeError(f"{build.repo} go.sum changed")
    with dest.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    if digest != build.sha256[target]:
        raise RuntimeError(f"{build.name} SHA256 mismatch: {digest}")
    print(f"Verified {dest.name} SHA256 {digest}", flush=True)
    return dest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--upstream", required=True, type=Path, help="parent of the two pinned git checkouts"
    )
    parser.add_argument("--target", required=True, choices=("linux", "windows"))
    parser.add_argument("--output", type=Path, help="new directory under an existing parent")
    parser.add_argument(
        "--dry-run", action="store_true", help="only verify pins and show build commands"
    )
    args = parser.parse_args()
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        parser.error("Build on Linux x86_64 or WSL2 x86_64")
    if not args.dry_run:
        if not args.output or not args.output.parent.is_dir():
            parser.error("--output requires an existing parent")
        if args.output.exists() or args.output.is_symlink():
            parser.error("output already exists; choose a new directory")
    try:
        with tempfile.TemporaryDirectory(prefix="storm-sidecars-") as path:
            binaries = [
                compile_one(
                    build, args.upstream, Path(path).resolve(), args.target, dry_run=args.dry_run
                )
                for build in BUILDS
            ]
            if args.dry_run:
                return
            args.output.mkdir(mode=0o700)
            for binary in binaries:
                with binary.open("rb") as src, (args.output / binary.name).open("xb") as dest:
                    shutil.copyfileobj(src, dest)
                    os.chmod(dest.fileno(), 0o700)
    except (OSError, RuntimeError, tarfile.TarError) as exc:
        raise SystemExit(str(exc)) from None


if __name__ == "__main__":
    main()
