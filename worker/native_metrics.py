"""Optional per-device runtime metrics sampling for NVIDIA (NVML) and Huawei Ascend (DCMI).

Execution contract and limitations:
- Designed strictly to run inside a short-lived, isolated worker subprocess.
  Timeout enforcement, crash isolation (e.g. C-library hangs or SIGSEGV), and
  process reaping are the responsibility of the external caller.
- Do not invoke these functions directly inside long-lived control-plane or
  scheduler processes.
- Standard library only; no third-party packages are installed or required.
  Optional native bindings are loaded lazily at call time.
- Both entry points degrade safely: any import failure, untrusted library path,
  initialization failure, non-zero return code, identity mismatch, out-of-range
  value, or unexpected exception returns an empty dict ``{}``. An empty dict
  means metrics were unavailable, not zero load or device failure.
- ``sample_nvidia`` targets full physical GPUs identified by canonical UUID,
  verifies the UUID back from the NVML handle, skips MIG devices/instances, and
  returns only the metrics actually readable from NVML.
- ``sample_ascend`` loads Huawei ``libdcmi.so`` only on Linux from hardcoded
  trusted absolute system paths owned by root and not group/world writable,
  without consulting ``LD_LIBRARY_PATH``. It queries only AI Core utilization
  (``input_type=2``) and never fabricates temperature, power, driver version,
  or health fields. DCMI process-level state is released when the short-lived
  subprocess exits.
"""

from __future__ import annotations

import ctypes
import importlib
import math
import os
import stat
import sys
from functools import cache
from pathlib import Path
from typing import Any

__all__ = ["sample_ascend", "sample_nvidia"]

_MAX_DEVICE_ID_LENGTH = 255
_MAX_DRIVER_VERSION_LENGTH = 128

_MIN_UTILIZATION_PCT = 0.0
_MAX_UTILIZATION_PCT = 100.0
_MIN_TEMPERATURE_C = -40.0
_MAX_TEMPERATURE_C = 200.0
_MIN_POWER_W = 0.0
_MAX_POWER_W = 10000.0

_MAX_ASCEND_CARD_ID = 255
_MAX_ASCEND_CHIP_ID = 255
_DCMI_OK = 0
_DCMI_UTILIZATION_TYPE_AICORE = 2

_TRUSTED_DCMI_LIBRARY_PATHS: tuple[str, ...] = (
    "/usr/local/Ascend/driver/lib64/libdcmi.so",
    "/usr/local/Ascend/driver/lib64/driver/libdcmi.so",
    "/usr/lib64/libdcmi.so",
    "/usr/lib/x86_64-linux-gnu/libdcmi.so",
    "/usr/lib/aarch64-linux-gnu/libdcmi.so",
)

_TRUSTED_DCMI_ROOT_DIRS: tuple[str, ...] = (
    "/usr/local/Ascend/driver/lib64/",
    "/usr/lib64/",
    "/usr/lib/",
)


def _is_exact_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_canonical_text(value: str, *, maximum: int) -> bool:
    if not value or value != value.strip():
        return False
    if len(value) > maximum:
        return False
    return not any(ord(ch) < 32 or ord(ch) == 127 for ch in value)


def _decode_text(raw: Any, *, maximum: int, strip: bool = False) -> str | None:
    if isinstance(raw, (bytes, bytearray)):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    elif isinstance(raw, str):
        text = raw
    else:
        return None
    if strip:
        text = text.strip()
    if not _is_canonical_text(text, maximum=maximum):
        return None
    return text


def _to_bounded_float(
    raw: Any,
    *,
    minimum: float,
    maximum: float,
    scale: float = 1.0,
) -> float | None:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    value = float(raw) * scale
    if not math.isfinite(value):
        return None
    if value < minimum or value > maximum:
        return None
    return value


def _is_mig_uuid(device_id: str) -> bool:
    return device_id.upper().startswith("MIG-")


def _nvml_get_handle_by_uuid(nvml_module: Any, device_id: str) -> Any:
    try:
        return nvml_module.nvmlDeviceGetHandleByUUID(device_id)
    except TypeError:
        return nvml_module.nvmlDeviceGetHandleByUUID(device_id.encode("utf-8"))


def _nvml_is_mig_handle(nvml_module: Any, handle: Any) -> bool:
    checker = getattr(nvml_module, "nvmlDeviceIsMigDeviceHandle", None)
    if not callable(checker):
        return False
    try:
        return bool(checker(handle))
    except Exception:
        return False


def _resolve_trusted_dcmi_path() -> str | None:
    if sys.platform != "linux":
        return None
    for candidate in _TRUSTED_DCMI_LIBRARY_PATHS:
        if not os.path.isabs(candidate):
            continue
        try:
            if not os.path.exists(candidate):
                continue
            resolved = os.path.realpath(candidate)
            if not any(resolved.startswith(root) for root in _TRUSTED_DCMI_ROOT_DIRS):
                continue
            file_stat = os.stat(resolved)
            parents = (path.stat() for path in Path(resolved).parents)
            if any(entry.st_uid or entry.st_mode & 0o022 for entry in parents):
                continue
        except OSError:
            continue
        if not stat.S_ISREG(file_stat.st_mode):
            continue
        if file_stat.st_uid != 0:
            continue
        if file_stat.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
            continue
        return resolved
    return None


@cache
def _load_dcmi_library() -> ctypes.CDLL | None:
    resolved_path = _resolve_trusted_dcmi_path()
    if resolved_path is None:
        return None
    try:
        library = ctypes.CDLL(resolved_path)
        library.dcmi_init.argtypes = []
        library.dcmi_init.restype = ctypes.c_int
        return library if library.dcmi_init() == _DCMI_OK else None
    except (AttributeError, OSError):
        return None


def sample_nvidia(device_id: str, nvml: Any = None) -> dict[str, float | str]:
    """Sample optional runtime metrics for a single NVIDIA GPU by canonical UUID.

    Returns a dict containing available keys among ``utilization_pct``,
    ``temperature_c``, ``power_w``, and ``driver_version`` together with
    ``source="nvml"``. Returns ``{}`` on invalid/MIG device IDs, UUID mismatch,
    unavailable NVML bindings, or any runtime error.
    """
    if not isinstance(device_id, str):
        return {}
    if not _is_canonical_text(device_id, maximum=_MAX_DEVICE_ID_LENGTH):
        return {}
    if _is_mig_uuid(device_id):
        return {}

    nvml_module = nvml
    if nvml_module is None:
        try:
            nvml_module = importlib.import_module("pynvml")
        except Exception:
            return {}

    initialized = False
    try:
        nvml_module.nvmlInit()
        initialized = True

        handle = _nvml_get_handle_by_uuid(nvml_module, device_id)
        resolved_uuid = _decode_text(
            nvml_module.nvmlDeviceGetUUID(handle),
            maximum=_MAX_DEVICE_ID_LENGTH,
        )
        if resolved_uuid is None or resolved_uuid != device_id:
            return {}
        if _is_mig_uuid(resolved_uuid) or _nvml_is_mig_handle(nvml_module, handle):
            return {}

        metrics: dict[str, float | str] = {}

        try:
            rates = nvml_module.nvmlDeviceGetUtilizationRates(handle)
            utilization = _to_bounded_float(
                getattr(rates, "gpu", None),
                minimum=_MIN_UTILIZATION_PCT,
                maximum=_MAX_UTILIZATION_PCT,
            )
            if utilization is not None:
                metrics["utilization_pct"] = utilization
        except Exception:
            pass

        try:
            temp_sensor = getattr(nvml_module, "NVML_TEMPERATURE_GPU", 0)
            temperature = _to_bounded_float(
                nvml_module.nvmlDeviceGetTemperature(handle, temp_sensor),
                minimum=_MIN_TEMPERATURE_C,
                maximum=_MAX_TEMPERATURE_C,
            )
            if temperature is not None:
                metrics["temperature_c"] = temperature
        except Exception:
            pass

        try:
            power_w = _to_bounded_float(
                nvml_module.nvmlDeviceGetPowerUsage(handle),
                minimum=_MIN_POWER_W,
                maximum=_MAX_POWER_W,
                scale=0.001,
            )
            if power_w is not None:
                metrics["power_w"] = power_w
        except Exception:
            pass

        try:
            driver_version = _decode_text(
                nvml_module.nvmlSystemGetDriverVersion(),
                maximum=_MAX_DRIVER_VERSION_LENGTH,
                strip=True,
            )
            if driver_version is not None:
                metrics["driver_version"] = driver_version
        except Exception:
            pass

        if not metrics:
            return {}
        metrics["source"] = "nvml"
        return metrics
    except Exception:
        return {}
    finally:
        if initialized:
            try:
                nvml_module.nvmlShutdown()
            except Exception:
                pass


def sample_ascend(card: int, chip: int, dcmi: Any = None) -> dict[str, float | str]:
    """Sample optional AI Core utilization for a single Huawei Ascend NPU via DCMI.

    Calls ``dcmi_init()`` and
    ``dcmi_get_device_utilization_rate(card_id, device_id, 2, &utilization_rate)``.
    Returns ``{"utilization_pct": <float>, "source": "dcmi"}`` on success and
    ``{}`` on non-Linux hosts (unless ``dcmi`` is injected), invalid IDs,
    untrusted/missing ``libdcmi.so``, non-zero return codes, or out-of-range
    values. Does not fabricate temperature, power, or driver version fields.
    """
    if not _is_exact_int(card) or not _is_exact_int(chip):
        return {}
    if card < 0 or card > _MAX_ASCEND_CARD_ID:
        return {}
    if chip < 0 or chip > _MAX_ASCEND_CHIP_ID:
        return {}

    dcmi_lib = dcmi
    if dcmi_lib is None:
        dcmi_lib = _load_dcmi_library()
        if dcmi_lib is None:
            return {}

    cfunc_type = getattr(ctypes, "_CFuncPtr", ())
    try:
        dcmi_init = dcmi_lib.dcmi_init
        dcmi_get_util = dcmi_lib.dcmi_get_device_utilization_rate

        if cfunc_type and isinstance(dcmi_init, cfunc_type):
            dcmi_init.argtypes = []
            dcmi_init.restype = ctypes.c_int
        if cfunc_type and isinstance(dcmi_get_util, cfunc_type):
            dcmi_get_util.argtypes = [
                ctypes.c_int,
                ctypes.c_int,
                ctypes.c_int,
                ctypes.POINTER(ctypes.c_uint),
            ]
            dcmi_get_util.restype = ctypes.c_int

        init_rc = dcmi_init() if dcmi is not None else _DCMI_OK
        if not _is_exact_int(init_rc) or init_rc != _DCMI_OK:
            return {}

        utilization_rate = ctypes.c_uint(0)
        rc = dcmi_get_util(
            card,
            chip,
            _DCMI_UTILIZATION_TYPE_AICORE,
            ctypes.byref(utilization_rate),
        )
        if not _is_exact_int(rc) or rc != _DCMI_OK:
            return {}

        utilization = _to_bounded_float(
            utilization_rate.value,
            minimum=_MIN_UTILIZATION_PCT,
            maximum=_MAX_UTILIZATION_PCT,
        )
        if utilization is None:
            return {}

        return {
            "utilization_pct": utilization,
            "source": "dcmi",
        }
    except Exception:
        return {}
