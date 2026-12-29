"""Compact per-process measurements. Keep all timed samples including GC pauses."""

import json
import sys
import time
from typing import Any


def report(name: str, samples: list[float]) -> None:
    usage: dict[str, Any] = {"process_cpu_s": round(time.process_time(), 3)}
    if sys.platform == "linux":
        import resource

        usage["peak_rss_mib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2)
    print(
        "SAMPLE",
        json.dumps(dict(name=name, ms=[round(t, 3) for t in samples], **usage)),
        flush=True,
    )
