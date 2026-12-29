"""Explicitly isolated NVIDIA acceptance. No arguments means no device or daemon access."""

import argparse
import asyncio
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from docker.client import DockerClient

from core.accelerators import AcceleratorDevice
from core.nvidia_runtime import load_nvidia_acceptance_contract
from scripts.o6_schedule import WORKER, Trial, private_trial
from worker.gpu_inventory import InventoryStatus, NvidiaSMIInventoryProvider
from worker.vllm_runtime import DockerVLLMRuntimeAdapter, VLLMContainerHandle, nvidia_uuid_set

ROOT = Path(__file__).resolve().parents[1]
PROFILES = ROOT / "runtime_profiles"
UUID = re.compile(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
LABEL = "mini.observatory.o6"
SOCKET = "unix:///var/run/docker.sock"
LIMITS = {
    "ready": {"ready_ms"},
    "inference": {"tokens", "elapsed_ms"},
    "sse": {"chunks", "first_content_ms", "done"},
    "disconnect": {"chunks", "first_content_ms", "done", "busy_observed", "idle_after_close_ms"},
    "concurrent": {"completed", "max_ms"},
}


def local_check() -> dict[str, object]:
    return {
        "mode": "read-only",
        "hardware": "REAL_HW_NOT_RUN",
        "os": platform.system(),
        "python": platform.python_version(),
        "commands": {
            tool: bool(shutil.which(tool)) for tool in ("docker", "nvidia-smi", "npu-smi")
        },
        "contracts": {
            name: (PROFILES / name).is_file()
            for name in ("nvidia-vllm-k8s.acceptance.json", "ascend-vllm-k8s.acceptance.json")
        },
    }


class Report:
    def __init__(self, path: Path, *, telemetry: bool = False) -> None:
        self.telemetry = telemetry
        self.run = uuid.uuid4().hex
        self.root = path
        self.root.mkdir(mode=0o700, exist_ok=False)
        self.events = self.root / "samples.jsonl"
        self.stage = "environment"
        self.cleanup_failed = False
        self.disconnect_unknown = False
        self.mark("begin", run_id=self.run, environment=local_check())

    def alias(self, identity: str) -> str:
        return hashlib.sha256((self.run + identity).encode()).hexdigest()[:16]

    def mark(self, stage: str, **fields: object) -> None:
        row = {"utc": datetime.now(UTC).isoformat(), "stage": stage, **fields}
        with self.events.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
        print(stage, flush=True)

    def finish(self, success: bool) -> None:
        self.mark(
            "complete" if success else "incomplete",
            last_stage=self.stage,
            cleanup_failed=self.cleanup_failed,
            disconnect_unknown=self.disconnect_unknown,
            hardware="PENDING_REVIEW" if success else "NOT_VERIFIED",
        )
        status = "流程完成。待人工复核" if success else "未完成"
        rows = [json.loads(line) for line in self.events.read_text(encoding="utf-8").splitlines()]
        lines = [
            "# O6 设备演练",
            "",
            status,
            "",
            "自动化不会签发 L3 或 L4。",
            "",
            "| UTC | 阶段 | 证据 |",
            "| --- | --- | --- |",
        ]
        for row in rows:
            stamp = row.pop("utc")
            stage = row.pop("stage")
            values = json.dumps(row, ensure_ascii=False)
            lines.append(f"| {stamp} | {stage} | `{values}` |")
        (self.root / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def select(
    devices: tuple[AcceleratorDevice, ...], wanted: list[str]
) -> tuple[AcceleratorDevice, ...]:
    chosen = tuple(d for d in devices if d.device_id in wanted)
    if (
        len(wanted) not in {1, 2}
        or len(set(wanted)) != len(wanted)
        or sorted(d.device_id for d in chosen) != sorted(wanted)
        or len({d.device_index for d in chosen}) != len(chosen)
        or any(
            d.fake
            or d.vendor.value != "nvidia"
            or d.health != "healthy"
            or not UUID.fullmatch(d.device_id)
            or not d.compute_arch
            or not re.fullmatch(r"[0-9]{1,2}\.[0-9]", d.compute_arch)
            or int(d.compute_arch.split(".")[0]) < 8
            for d in chosen
        )
    ):
        raise ValueError("not a complete eligible NVIDIA set")
    return chosen


_MODEL_METADATA = {
    "config.json",
    "generation_config.json",
    "model.safetensors.index.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "special_tokens_map.json",
    "added_tokens.json",
    "vocab.json",
    "tokenizer.model",
    "merges.txt",
    "chat_template.jinja",
    "chat_template.json",
}


def model_digest(path: Path) -> str:
    if (
        not path.is_dir()
        or path.is_symlink()
        or any(c in str(path.resolve(strict=True)) for c in ",\r\n")
    ):
        raise ValueError("unsupported mount")
    files = sorted(path.iterdir())
    names = {p.name for p in files}
    if not (
        {"config.json", "tokenizer.json"} <= names
        and any(p.suffix == ".safetensors" for p in files)
    ):
        raise ValueError("missing offline weights")
    digest = hashlib.sha256()
    for item in files:
        if (
            item.is_symlink()
            or not item.is_file()
            or item.stat().st_nlink != 1
            or (
                item.name not in _MODEL_METADATA
                and not re.fullmatch(r"model(?:-[0-9]{5}-of-[0-9]{5})?\.safetensors", item.name)
            )
        ):
            raise ValueError("provide an isolated, flat model directory")
        with item.open("rb") as fp:
            digest.update(item.name.encode() + b"\0" + hashlib.file_digest(fp, "sha256").digest())
    return digest.hexdigest()


def command(args: list[str], *, source: str | None = None, timeout: int = 20) -> str:
    result = subprocess.run(
        args,
        check=True,
        timeout=timeout,
        text=True,
        input=source,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env={"PATH": os.environ["PATH"]},
    )
    if len(result.stdout) > 65536:
        raise ValueError("response too large")
    return result.stdout.strip()


def docker(*args: str, source: str | None = None, timeout: int = 20) -> str:
    return command(["docker", "--host", SOCKET, *args], source=source, timeout=timeout)


def owned(name: str, run: str) -> str:
    info = docker(
        "container", "inspect", "--format", '{{.Id}} {{index .Config.Labels "' + LABEL + '"}}', name
    )
    ident, tag = info.split()
    if tag != run or not re.fullmatch("[a-f0-9]{64}", ident):
        raise ValueError("unverified ownership")
    return ident


@contextmanager
def container(report: Report, image: str, ids: list[str], model: Path) -> Iterator[str]:
    name = "mini-o6-" + report.run
    devices = ",".join(ids)
    report.stage = "deploy"
    report.mark("create-intent", run_id=report.run)
    ident = None
    try:
        ident = docker(
            "create",
            "--pull",
            "never",
            "--network",
            "none",
            "--name",
            name,
            "--label",
            f"{LABEL}={report.run}",
            "--gpus",
            f'"device={devices}"',
            "--env",
            "NVIDIA_VISIBLE_DEVICES=" + devices,
            "--env",
            "HF_HUB_OFFLINE=1",
            "--env",
            "MINI_O6_CONTAINER=1",
            "--env",
            "VLLM_HOST_IP=127.0.0.1",
            "--env",
            "NCCL_SOCKET_IFNAME=lo",
            "--env",
            "GLOO_SOCKET_IFNAME=lo",
            "--env",
            "VLLM_NO_USAGE_STATS=1",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges=true",
            "--pids-limit",
            "512",
            "--shm-size",
            "2g",
            "--mount",
            f"type=bind,src={model},dst=/model,readonly",
            "--entrypoint",
            "python3",
            image,
            "-I",
            "-c",
            "import time;time.sleep(1800)",
        )
        if owned(name, report.run) != ident:
            raise ValueError("container ID mismatch")
        docker("start", ident, timeout=90)
        report.mark("deployed", network="none")
        yield ident
    finally:
        # Also handle Docker create timeouts. Never remove by name alone.
        try:
            target = owned(name, report.run)
            if ident is not None and target != ident:
                raise RuntimeError("container changed since creation")
            docker("rm", "--force", "--volumes", target, timeout=45)
        except Exception:
            report.cleanup_failed = True
            report.mark("cleanup-unconfirmed", run_id=report.run)
            raise
        report.mark("container-removed")


def probe(ident: str, mode: str, arg: str = "") -> dict[str, int]:
    source = Path(__file__).with_name("o6_probe.py").read_text(encoding="utf-8")
    raw = docker(
        "exec",
        "-i",
        ident,
        "python3",
        "-I",
        "-",
        mode,
        arg,
        source=source,
        timeout=510 if mode == "ready" else 110,
    )
    result = json.loads(raw)
    if mode == "compute":
        expected = {"devices", *(f"peak_bytes_{i}" for i in range(int(arg)))}
    else:
        expected = LIMITS[mode]
    if mode == "disconnect" and isinstance(result, dict) and "idle_after_close_ms" not in result:
        expected = expected - {"idle_after_close_ms"}
    if (
        not isinstance(result, dict)
        or set(result) != expected
        or any(type(v) is not int or not 0 <= v < 2**60 for v in result.values())
    ):
        raise ValueError("invalid probe fields")
    if mode == "compute" and (
        result["devices"] != int(arg)
        or any(result[f"peak_bytes_{i}"] < 8 * 1024 * 1024 for i in range(int(arg)))
    ):
        raise ValueError("missing compute evidence")
    if (
        (
            mode == "disconnect"
            and (
                result["busy_observed"] not in (0, 1)
                or ("idle_after_close_ms" in result and not result["busy_observed"])
            )
        )
        or (mode == "inference" and not result["tokens"])
        or (mode == "concurrent" and result["completed"] != 2)
        or (
            mode in {"sse", "disconnect"}
            and (not result["chunks"] or result["done"] != int(mode == "sse"))
        )
    ):
        raise ValueError("incomplete inference evidence")
    return result


def memory_used(ident: str, devices: list[str]) -> dict[str, int]:
    raw = docker(
        "exec", ident, "nvidia-smi", "--query-gpu=uuid,memory.used", "--format=csv,noheader,nounits"
    )
    used = {}
    for line in raw.splitlines():
        key, value = line.split(",")
        if key in used or not re.fullmatch(r"[0-9]{1,8}", value.strip()):
            raise ValueError("invalid memory sample")
        used[key] = int(value)
    if sorted(devices) != sorted(used):
        raise ValueError("memory sample inventory mismatch")
    return used


def engine(ident: str, devices: list[str], version: str, report: Report, *, cycle: int) -> None:
    report.stage = "model"
    before = memory_used(ident, devices)
    docker(
        "exec",
        "-d",
        ident,
        "python3",
        "-m",
        "vllm.entrypoints.openai.api_server",
        "--host",
        "127.0.0.1",
        "--port",
        "8000",
        "--model",
        "/model",
        "--served-model-name",
        "o6",
        "--tensor-parallel-size",
        str(len(devices)),
        "--max-model-len",
        "1024",
        "--gpu-memory-utilization",
        "0.75",
        "--load-format",
        "safetensors",
    )
    modes = tuple(LIMITS) if cycle == 1 else ("ready", "inference")
    for mode in modes:
        report.stage = mode
        sample = probe(ident, mode, version)
        report.mark(mode, cycle=cycle, **sample)
        if mode == "disconnect" and "idle_after_close_ms" not in sample:
            report.disconnect_unknown = True
            report.mark("disconnect-idle-unknown", cycle=cycle)
        if mode == "ready":
            # Reuse the runtime's CUDA/PID sampler with this kit's ownership label.
            # Declaring a controller-managed replica would invite unrelated reconciliation.
            report.stage = "model-residency"
            with closing(DockerClient(base_url=SOCKET, timeout=15)) as client:
                adapter = DockerVLLMRuntimeAdapter(
                    cluster_id=report.run, endpoint_host="127.0.0.1", client=client
                )
                observation = adapter._sample_gpu(
                    VLLMContainerHandle(ident, ident[:12]),
                    nvidia_uuid_set(devices),
                    {LABEL: report.run},
                )
            report.mark(
                "model-residency",
                cycle=cycle,
                visible=observation.device_count,
                occupied=observation.occupied_device_count,
            )
            after = memory_used(ident, devices)
            report.mark(
                "model-memory",
                cycle=cycle,
                samples=[
                    {
                        "device": report.alias(key),
                        "before_mib": before[key],
                        "after_mib": after[key],
                    }
                    for key in devices
                ],
            )
            if any(after[key] <= before[key] for key in devices):
                raise RuntimeError("GPU memory increase not observed")


def identity(ident: str, expected: list[str]) -> None:
    raw = docker("exec", ident, "nvidia-smi", "--query-gpu=uuid", "--format=csv,noheader")
    if sorted(raw.splitlines()) != sorted(expected):
        raise ValueError("visible device set differs from reservation")


async def observe(trial: Trial, task: uuid.UUID | None, report: Report) -> None:
    if report.telemetry:
        try:
            result = await asyncio.to_thread(
                subprocess.run,
                [
                    sys.executable,
                    "-m",
                    "worker.device_metrics",
                    "--worker-id",
                    WORKER,
                    "--vendor",
                    "nvidia",
                ],
                cwd=ROOT,
                env={
                    k: os.environ[k]
                    for k in ("PATH", "LD_LIBRARY_PATH", "MINI_DEVICE_METRICS_DIR")
                    if k in os.environ
                },
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=25,
                check=False,
            )
            if result.returncode:
                report.mark("telemetry-unavailable")
        except (OSError, subprocess.TimeoutExpired):
            report.mark("telemetry-unavailable")
    report.mark("observatory", **await trial.observe(task))


async def run_trial(trial: Trial, model: Path, version: str, report: Report) -> None:
    report.stage = "scheduler"
    await observe(trial, None, report)
    task = await trial.submit()
    for cycle in (1, 2):
        execution, ids = await trial.assign(task)
        report.mark(
            "reserved",
            cycle=cycle,
            devices=[report.alias(key) for key in ids],
            execution=report.alias(str(execution)),
        )
        await observe(trial, task, report)
        with container(report, trial.image, ids, model) as ident:
            report.stage = "visible"
            identity(ident, ids)
            await trial.running(task, execution)
            report.mark("visible", matched=[report.alias(key) for key in ids])
            report.stage = "compute"
            report.mark("compute", **probe(ident, "compute", str(len(ids))))
            if cycle == 1:
                report.stage = "contention"
                next_task = await trial.contention()
                await observe(trial, task, report)
                report.mark("contender-queued")
            engine(ident, ids, version, report, cycle=cycle)
            await observe(trial, task, report)
            if cycle == 1:
                report.stage = "fault"
                docker("kill", "--signal", "KILL", ident)
                if docker("wait", ident) != "137":
                    raise RuntimeError("unexpected exit")
                report.mark("killed", exit_code=137)
        report.stage = "release"
        await trial.finish(task, execution, success=cycle == 2)
        await observe(trial, None, report)
        if cycle == 1:
            task = next_task
    report.mark("reallocated-and-released")


async def execute(model: Path, wanted: list[str], report: Report) -> None:
    if platform.system() != "Linux":
        raise RuntimeError("isolated Linux host required")
    profile = load_nvidia_acceptance_contract(PROFILES / "nvidia-vllm-k8s.acceptance.json")
    report.stage = "host"
    inventory = NvidiaSMIInventoryProvider().discover()
    if inventory.status != InventoryStatus.AVAILABLE or not inventory.devices:
        reason = (
            inventory.message
            if inventory.message
            in {
                "command_not_found",
                "command_timeout",
                "command_failed",
                "invalid_utf8",
                "invalid_output_type",
                "output_too_large",
            }
            else "invalid_or_empty"
        )
        report.mark("inventory-unavailable", state=inventory.status.value, reason=reason)
        raise RuntimeError("host inventory unavailable")
    selected = select(inventory.devices, wanted)
    samples = []
    for d in selected:
        version = command(
            ["nvidia-smi", "-i", d.device_id, "--query-gpu=driver_version", "--format=csv,noheader"]
        )
        if not re.fullmatch(r"\d{2,4}(?:\.\d{1,4}){1,3}", version):
            raise ValueError("unexpected driver")
        if command(
            ["nvidia-smi", "-i", d.device_id, "--query-compute-apps=pid", "--format=csv,noheader"]
        ):
            raise RuntimeError("device in use")
        samples.append(
            {
                "slot": d.device_index,
                "device": report.alias(d.device_id),
                "driver": version,
                "compute": d.compute_arch,
                "total_mib": d.memory_total_mb,
                "free_mib": d.memory_free_mb,
            }
        )
    report.mark("host", samples=samples)
    report.stage = "artifacts"
    docker("image", "inspect", "--format", "{{.Id}}", profile.image_reference)
    report.mark("artifacts", image=profile.image_reference, model_sha256=model_digest(model))
    async with private_trial(profile.image_reference, selected) as trial:
        await run_trial(
            trial, await asyncio.to_thread(model.resolve, strict=True), profile.vllm_version, report
        )


def _terminate(signum: int, _frame: object) -> None:
    # Keep a second ordinary termination from interrupting owned-container cleanup.
    signal.signal(signum, signal.SIG_IGN)
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--isolated", action="store_true")
    parser.add_argument("--telemetry", action="store_true")
    parser.add_argument("--device", action="append", default=[])
    parser.add_argument("--model", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if not args.execute:
        print(json.dumps(local_check()))
        return 0
    if not (
        args.isolated
        and args.model
        and args.output
        and len(args.device) in {1, 2}
        and len(set(args.device)) == len(args.device)
        and all(UUID.fullmatch(i) for i in args.device)
    ):
        parser.error(
            "requires --isolated, one or two full GPU UUIDs, --model and new --output directory"
        )
    try:
        report = Report(args.output, telemetry=args.telemetry)
    except OSError:
        print("Cannot create a new private output directory")
        return 2
    success = False
    previous_handler = signal.signal(signal.SIGTERM, _terminate)
    try:
        previous = os.environ.pop("MINI_DEVICE_METRICS_DIR", None)
        try:
            with tempfile.TemporaryDirectory(prefix="mini-o6-private-") as directory:
                if args.telemetry:
                    os.environ["MINI_DEVICE_METRICS_DIR"] = directory
                asyncio.run(execute(args.model, args.device, report))
        finally:
            os.environ.pop("MINI_DEVICE_METRICS_DIR", None)
            if previous is not None:
                os.environ["MINI_DEVICE_METRICS_DIR"] = previous
        success = not report.disconnect_unknown
    except (Exception, KeyboardInterrupt):
        # Do not print command lines, paths, IDs, model responses or arbitrary error bodies.
        print("Stopped at", report.stage)
    finally:
        try:
            report.finish(success)
        finally:
            signal.signal(signal.SIGTERM, previous_handler)
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
