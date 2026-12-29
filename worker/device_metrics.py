"""Optional same-host sampler. Only the disposable child loads vendor libraries."""

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from core.event_journal import Event, EventJournal
from scheduler.evidence_store import EvidenceStore, _check_private, _ensure_private_root

TTL = 30


class Sample(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, strict=True)
    source: Literal["nvml", "dcmi"]
    sampled_at: AwareDatetime
    utilization_pct: float | None = Field(None, ge=0, le=100)
    temperature_c: float | None = Field(None, ge=-40, le=200)
    power_w: float | None = Field(None, ge=0, le=10000)
    driver_version: str | None = Field(None, max_length=128, pattern=r"^[\w.+ -]+$")


class DeviceRecord(BaseModel):
    """Inventory and optional vendor readings only, never tenant identities or raw UUIDs."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)
    device_index: int = Field(ge=0)
    vendor: Literal["nvidia", "huawei-ascend"]
    model: str = Field(min_length=1, max_length=255)
    memory_total_mb: int = Field(gt=0)
    memory_free_mb: int = Field(ge=0)
    health: str
    compute_arch: str | None = None
    capabilities: list[str] = Field(default_factory=list)
    telemetry: Sample | None = None


def history(*, write: bool = False) -> EventJournal | None:
    directory = os.environ.get("MINI_DEVICE_METRICS_DIR")
    if not directory or not Path(directory).is_absolute():
        return None
    root = Path(directory) / "device-history-v1"
    if sys.platform == "win32" and root.drive.startswith("\\\\"):
        raise PermissionError("local directory required")
    if write:
        _ensure_private_root(root)
    elif root.exists() or root.is_symlink():
        _check_private(root)
    return EventJournal(root / "samples.sqlite3")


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
    observed_at = datetime.now(UTC)
    batch = uuid.uuid4().hex
    count = 0
    records: list[Event] = []
    for device in inventory.devices:
        if (
            device.fake
            or device.vendor != vendor
            or device.kubernetes_resource_name
            or getattr(device, "health", None) == "inventory-only"
        ):
            continue
        try:
            at = datetime.now(UTC)
            if nvidia:
                values = sample_nvidia(device.device_id)
            else:
                _, card, chip = device.device_id.split("-")
                values = sample_ascend(int(card), int(chip))
            sample = Sample.model_validate({**values, "sampled_at": at}) if values else None
            identity = key(worker, vendor, device.device_id)
            if sample is not None and not 0 <= (at - observed_at).total_seconds() <= 20:
                sample = None
            if sample is not None:
                store.put(identity, sample.model_dump_json().encode())
                count += 1
            record = DeviceRecord.model_validate(device).model_copy(update={"telemetry": sample})
            records.append(
                Event(
                    stream=identity,
                    kind="device.sample",
                    key=batch,
                    observed_at=observed_at,
                    payload=record.model_dump(mode="json"),
                )
            )
        except (OSError, ValueError, RuntimeError):
            continue
    if records:
        try:
            journal = history(write=True)
            if journal is not None:
                journal.append(records)
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            print("history unavailable; live samples are independent", file=sys.stderr)
            return -1
    return count


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--vendor", required=True, choices=("nvidia", "huawei-ascend"))
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--rounds", type=int, default=1, help="1-8640 isolated sampling rounds")
    parser.add_argument("--interval", type=int, default=10, help="seconds between rounds (1-3600)")
    args = parser.parse_args()
    if not 1 <= args.rounds <= 8640 or not 1 <= args.interval <= 3600:
        parser.error("rounds must be 1-8640 and interval 1-3600")
    if args.child:
        count = collect(args.worker_id, args.vendor)
        if count < 0:
            return 3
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
    status = 0
    for i in range(args.rounds):
        if i:
            time.sleep(args.interval)
        try:
            result = subprocess.run(
                [sys.executable, "-m", "worker.device_metrics", *sys.argv[1:], "--child"],
                env=env,
                timeout=20,
                check=False,
            )
            if result.returncode:
                status = max(status, result.returncode if result.returncode > 0 else 2)
        except (OSError, subprocess.TimeoutExpired):
            print("sampler unavailable or timed out", file=sys.stderr)
            status = max(status, 2)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
