"""Optional same-host sampler. Only the disposable child loads vendor libraries."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from scheduler.evidence_store import EvidenceStore

TTL = 30


class Sample(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, strict=True)
    source: Literal["nvml", "dcmi"]
    sampled_at: AwareDatetime
    utilization_pct: float | None = Field(None, ge=0, le=100)
    temperature_c: float | None = Field(None, ge=-40, le=200)
    power_w: float | None = Field(None, ge=0, le=10000)
    driver_version: str | None = Field(None, max_length=128, pattern=r"^[\w.+ -]+$")


def key(worker: str, vendor: str, device: str) -> str:
    return hashlib.sha256(json.dumps([worker, vendor, device]).encode()).hexdigest()[:32]


def _store() -> EvidenceStore | None:
    directory = os.getenv("MINI_DEVICE_METRICS_DIR")
    if not directory or not Path(directory).is_absolute():
        return None
    return EvidenceStore(Path(directory), 512, TTL)


def snapshot(keys: dict[str, str]) -> dict[str, Sample]:
    if not keys:
        return {}
    try:
        store = _store()
        if not store or not store.root.is_dir():
            return {}
        data = store.read(set(keys))
    except (OSError, ValueError, RuntimeError):
        return {}
    out = {}
    for identity, payload in data.items():
        try:
            sample = Sample.model_validate_json(payload)
            age = (datetime.now(UTC) - sample.sampled_at).total_seconds()
            if 0 <= age <= TTL and keys[identity] == sample.source:
                out[identity] = sample
        except (ValueError, OverflowError):
            continue
    return out


def collect(worker: str, vendor: str) -> int:
    from worker.gpu_inventory import AscendNpuSMIInventoryProvider, NvidiaSMIInventoryProvider
    from worker.native_metrics import sample_ascend, sample_nvidia

    store = _store()
    if store is None:
        raise SystemExit("MINI_DEVICE_METRICS_DIR must be an absolute private path")
    nvidia = vendor == "nvidia"
    provider = NvidiaSMIInventoryProvider() if nvidia else AscendNpuSMIInventoryProvider()
    inventory = provider.discover()
    count = 0
    for device in inventory.devices:
        if device.fake or device.vendor != vendor or device.kubernetes_resource_name:
            continue
        try:
            at = datetime.now(UTC)
            if nvidia:
                values = sample_nvidia(device.device_id)
            else:
                _, card, chip = device.device_id.split("-")
                values = sample_ascend(int(card), int(chip))
            if values:
                sample = Sample.model_validate({**values, "sampled_at": at})
                store.put(key(worker, vendor, device.device_id), sample.model_dump_json().encode())
                count += 1
        except (OSError, ValueError, RuntimeError):
            continue
    return count


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--vendor", required=True, choices=("nvidia", "huawei-ascend"))
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        count = collect(args.worker_id, args.vendor)
        print(json.dumps({"sampled": count, "vendor": args.vendor}))
        return 0 if count else 2
    env = {
        k: os.environ[k]
        for k in (
            "PATH",
            "SystemRoot",
            "USERPROFILE",
            "HOME",
            "MINI_DEVICE_METRICS_DIR",
        )
        if k in os.environ
    }
    try:
        result = subprocess.run(
            [sys.executable, "-m", "worker.device_metrics", *sys.argv[1:], "--child"],
            env=env,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        print("sampler unavailable or timed out", file=sys.stderr)
        return 2
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
