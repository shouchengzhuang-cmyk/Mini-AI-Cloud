"""Isolated AIPerf CLI streaming comparison against one owned STORM replica."""

import argparse
import asyncio
import hashlib
import json
import math
import os
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

COUNT = 6
SEED = 42
TOKENS = 8
INPUT_WORDS = 16
VERSION = "0.15.0"


def isolate() -> None:
    if sys.platform != "linux":
        raise SystemExit("Run on Linux with unprivileged user and network namespaces")
    ns = os.readlink("/proc/self/ns/net")
    parent = os.getenv("STORM_PARENT_NETNS")
    if not parent:
        # No caller credentials, proxy settings, model caches or service addresses.
        env = {
            "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
            "STORM_PARENT_NETNS": ns,
            "LANG": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        os.execvpe(
            "unshare",
            [
                "unshare",
                "-Urnpimf",
                "--kill-child=KILL",
                "--mount-proc",
                "--",
                sys.executable,
                "-B",
                str(Path(__file__).resolve()),
                *sys.argv[1:],
            ],
            env,
        )
    if os.getpid() != 1 or ns == parent or socket.if_nameindex() != [(1, "lo")]:
        raise SystemExit("Refusing to run outside a fresh loopback-only namespace")
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:2])


def tokenizer(path: Path, words: list[str]) -> None:
    path.mkdir()
    vocab = {word: i for i, word in enumerate(["[UNK]", *sorted(set(words))])}
    (path / "tokenizer.json").write_text(
        json.dumps(
            {
                "version": "1.0",
                "added_tokens": [],
                "pre_tokenizer": {"type": "WhitespaceSplit"},
                "model": {"type": "WordLevel", "vocab": vocab, "unk_token": "[UNK]"},
            }
        )
    )
    (path / "tokenizer_config.json").write_text(
        json.dumps(
            {
                "tokenizer_class": "PreTrainedTokenizerFast",
                "unk_token": "[UNK]",
                "model_max_length": 4096,
            }
        )
    )


def verify(root: Path, port: int, events: list[dict[str, Any]]) -> None:
    """Publish only numeric measurements. Keep the CLI's local paths and host metadata private."""
    folder = root / "aiperf"
    export = json.loads((folder / "profile_export_aiperf.json").read_bytes())
    records = (folder / "profile_export.jsonl").read_bytes()
    config = export["input_config"]
    endpoint = config["endpoint"]
    (dataset,) = config["datasets"]
    if not (
        export["aiperf_version"] == VERSION
        and export["is_complete"]
        and not export["was_cancelled"]
        and not export["error_summary"]
        and export["request_error_rate"]["avg"] == 0
        and export["completed_request_count"]["avg"] == COUNT
        and export["total_usage_completion_tokens"]["avg"] == COUNT * TOKENS
        and export["total_usage_prompt_tokens"]["avg"] == COUNT * INPUT_WORDS
        and endpoint["urls"] == [f"http://127.0.0.1:{port}"]
        and endpoint["streaming"]
        and endpoint["use_server_token_count"]
        and dataset["format"] == "raw_payload"
        and dataset["entries"] == COUNT
        and not any(
            config[k]["enabled"] for k in ("gpu_telemetry", "server_metrics", "network_latency")
        )
    ):
        raise SystemExit("AIPerf did not complete the expected isolated workload")
    engine = [e for e in events if e["kind"] == "engine"]
    if (
        len(engine) != COUNT
        or len({e["request_id"] for e in engine}) != COUNT
        or not all(e["generation_complete"] and e["generated"] == TOKENS for e in engine)
        or events[-1].get("exit_code") != 0
        or events[-1]["forced"]
    ):
        raise SystemExit("Replica generation or shutdown not confirmed")
    samples = []
    for line in records.splitlines():
        row = json.loads(line)
        m = row["metrics"]
        if (
            row["metadata"]["was_cancelled"]
            or m["usage_completion_tokens"]["value"] != TOKENS
            or m["usage_prompt_tokens"]["value"] != INPUT_WORDS
            or m["http_req_chunks_received"]["value"] < 2
        ):
            raise SystemExit("Incomplete streamed request")
        sample: dict[str, int | float] = {"session": int(row["metadata"]["session_num"])}
        for metric, key in (("time_to_first_token", "ttft_ms"), ("inter_token_latency", "itl_ms")):
            value = float(m[metric]["value"])
            if not math.isfinite(value) or value <= 0 or m[metric]["unit"] != "ms":
                raise SystemExit(f"Invalid {metric}")
            sample[key] = value
        samples.append(sample)
    if sorted(s["session"] for s in samples) != list(range(COUNT)):
        raise SystemExit("Duplicate or missing AIPerf sessions")
    result = {
        "aiperf_version": VERSION,
        "engine": "storm.sim",
        "mode": "simulation",
        "through_gateway": False,
        "network": "private_loopback",
        "stream": True,
        "seed": SEED,
        "concurrency": 2,
        "completed": COUNT,
        "errors": 0,
        "input_words_each": INPUT_WORDS,
        "output_tokens": sum(e["generated"] for e in engine),
        "ttft_p50_ms": export["time_to_first_token"]["p50"],
        "itl_p50_ms": export["inter_token_latency"]["p50"],
        "requests_per_second": export["request_throughput"]["avg"],
        "dataset_sha256": hashlib.sha256((root / "storm.jsonl").read_bytes()).hexdigest(),
        "records_sha256": hashlib.sha256(records).hexdigest(),
        "samples": samples,
    }
    (root / "summary.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")


async def profile(venv: Path, root: Path, work: Path) -> None:
    sys.path.insert(0, str(Path.cwd()))
    from storm.replica import Replica
    from storm.sim import MODEL, WORDS
    from storm.traffic import aiperf_jsonl, plan

    env = {
        "PATH": f"{venv}/bin:/usr/bin:/bin",
        "HOME": str(work),
        "TMPDIR": str(work),
        "HF_HOME": str(work / "hf"),
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONNOUSERSITE": "1",
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "HF_HUB_DISABLE_TELEMETRY": "1",
        "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
        "DO_NOT_TRACK": "1",
        "OTEL_SDK_DISABLED": "true",
        "TOKENIZERS_PARALLELISM": "false",
        "OMP_NUM_THREADS": "1",
        "OPENBLAS_NUM_THREADS": "1",
        "RAYON_NUM_THREADS": "1",
        "CUDA_VISIBLE_DEVICES": "",
    }
    version = (
        await asyncio.to_thread(
            subprocess.check_output,
            [
                str(venv / "bin/python"),
                "-I",
                "-B",
                "-c",
                "from importlib.metadata import version;print(version('aiperf'))",
            ],
            cwd=work,
            env=env,
            text=True,
        )
    ).strip()
    if version != VERSION:
        raise SystemExit(f"AIPerf {VERSION} required")
    await asyncio.to_thread(root.mkdir, mode=0o700)
    items = plan(
        {
            "count": COUNT,
            "seed": SEED,
            "input_tokens": INPUT_WORDS,
            "output_tokens": TOKENS,
            "stream": True,
        }
    )
    data = root / "storm.jsonl"
    data.write_text(aiperf_jsonl(items), encoding="utf-8")
    words = json.loads(data.read_text().splitlines()[0])["messages"][0]["content"].split()
    tokenizer(work / "words", [*words, *(w.strip() for w in WORDS)])
    events: list[dict[str, Any]] = []
    replica = Replica(
        "r1",
        "w1",
        "balanced",
        2,
        SEED,
        lambda kind, detail: events.append({"kind": kind, **detail}),
    )
    port = await replica.start(None)
    try:
        command = [
            str(venv / "bin/aiperf"),
            "profile",
            "--model",
            MODEL,
            "--url",
            f"http://127.0.0.1:{port}",
            "--endpoint-type",
            "chat",
            "--input-file",
            str(data),
            "--custom-dataset-type",
            "raw-payload",
            "--tokenizer",
            str(work / "words"),
            "--streaming",
            "--use-server-token-count",
            "--use-legacy-max-tokens",
            "--request-count",
            str(COUNT),
            "--concurrency",
            "2",
            "--workers-max",
            "1",
            "--record-processors",
            "1",
            "--random-seed",
            str(SEED),
            "--no-gpu-telemetry",
            "--no-server-metrics",
            "--no-auto-plot",
            "--ui",
            "none",
            "--export-level",
            "records",
            "--output-artifact-dir",
            str(root / "aiperf"),
        ]
        with (root / "cli.log").open("xb") as log:
            child = await asyncio.create_subprocess_exec(
                *command,
                env=env,
                cwd=work,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            try:
                async with asyncio.timeout(150):
                    status = await child.wait()
            finally:
                if child.returncode is None:
                    child.kill()
                    await child.wait()
    finally:
        await replica.stop()
        (root / "engine.json").write_text(json.dumps(events, indent=2))
    if status != 0:
        raise SystemExit(f"AIPerf exited {status}; see private cli.log")
    if replica.telemetry_errors:
        raise SystemExit("Replica dropped observations")
    verify(root, port, events)
    print(f"AIPerf {version}: verified {COUNT} streamed requests. See summary.json")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--aiperf-env", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not (Path.cwd() / "storm/traffic.py").is_file():
        parser.error("Run from the Mini source root")
    if args.output.exists() or args.output.is_symlink() or not args.output.parent.is_dir():
        parser.error("A new output directory under an existing parent is required")
    isolate()
    with tempfile.TemporaryDirectory(prefix="storm-aip-") as work:
        asyncio.run(
            profile(args.aiperf_env.resolve(strict=True), args.output.absolute(), Path(work))
        )


if __name__ == "__main__":
    main()
