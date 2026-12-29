"""No accelerators, network listeners, real Docker commands or model loading."""

import json
import signal
import subprocess
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from scripts import o6_kit as kit
from scripts import o6_probe
from scripts.o6_probe import idle
from scripts.o6_schedule import private_trial
from worker.gpu_inventory import parse_nvidia_smi_csv

A = "GPU-10000000-0000-0000-0000-000000000001"
B = "GPU-20000000-0000-0000-0000-000000000002"
IMAGE = "example.invalid/o6@sha256:" + "1" * 64


def test_guard_no_implicit_hardware(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("external command")

    monkeypatch.setattr(subprocess, "run", forbidden)
    assert kit.main([]) == 0
    assert json.loads(capsys.readouterr().out)["hardware"] == "REAL_HW_NOT_RUN"
    for args in (
        ["--execute"],
        ["--execute", "--model", "unused", "--device", A, "--output", "unused"],
        [
            "--execute",
            "--isolated",
            "--model",
            "unused",
            "--device",
            A,
            "--device",
            A,
            "--output",
            "unused",
        ],
    ):
        with pytest.raises(SystemExit):
            kit.main(args)


def test_exact_device_set(monkeypatch: pytest.MonkeyPatch) -> None:
    devices = parse_nvidia_smi_csv(
        f"{A},0,example,8000,7000,8.0\n{B},1,example,8000,7000,8.0"
    ).devices
    assert len(kit.select(devices, [B, A])) == 2
    for unexpected, wanted in (
        ((replace(devices[0], fake=True),), [A]),
        ((), [A]),
        (devices[:1], [B]),
        ((devices[0], devices[0]), [A, B]),
    ):
        with pytest.raises(ValueError):
            kit.select(unexpected, wanted)
    monkeypatch.setattr(kit, "docker", lambda *a: A + "\n" + A)
    with pytest.raises(ValueError):
        kit.identity("container", [A, B])


def test_offline_model_manifest(tmp_path: Path) -> None:
    for name in ("config.json", "tokenizer.json", "model.safetensors"):
        (tmp_path / name).write_text("fixture")
    first = kit.model_digest(tmp_path)
    (tmp_path / "model.safetensors").write_text("changed")
    assert kit.model_digest(tmp_path) != first
    (tmp_path / "credentials.json").write_text("private")
    with pytest.raises(ValueError):
        kit.model_digest(tmp_path)


@pytest.mark.parametrize(
    "payload",
    [
        {"chunks": 1, "done": 1, "first_content_ms": 3, "body": "sensitive"},
        {"chunks": 0, "done": 1, "first_content_ms": 3},
        {"chunks": 1, "done": 0, "first_content_ms": 3},
        {"chunks": 1, "done": 1, "first_content_ms": True},
    ],
)
def test_probe_fail_closed(payload: dict[str, object], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kit, "docker", lambda *a, **kw: json.dumps(payload))
    with pytest.raises(ValueError):
        kit.probe("container", "sse")


def test_disconnect_requires_idle_counters() -> None:
    running = 'vllm:num_requests_running{model_name="o6"} 0.0'
    waiting = 'vllm:num_requests_waiting{model_name="o6"} 0.0'
    assert idle(running + "\n" + waiting)
    assert not idle(running)
    assert not idle(running + "\n" + waiting + "\nvllm:num_requests_running 1")


@pytest.mark.parametrize("wrong_owner", [False, True])
def test_owned_cleanup_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, wrong_owner: bool
) -> None:
    report = kit.Report(tmp_path / "run")
    calls = []
    ident = "a" * 64

    def docker(*args: str, **kw: object) -> str:
        calls.append(args)
        if args[0] == "create":
            return ident
        if args[0] == "container":
            return ident + " " + ("other" if wrong_owner else report.run)
        return ""

    monkeypatch.setattr(kit, "docker", docker)
    with pytest.raises(ValueError):
        with kit.container(report, IMAGE, [A], tmp_path):
            raise ValueError("sensitive")
    report.finish(False)
    log = report.events.read_text(encoding="utf-8")
    assert A not in log and "sensitive" not in log
    assert report.cleanup_failed == wrong_owner
    removes = [c for c in calls if c[0] == "rm"]
    assert removes == ([] if wrong_owner else [("rm", "--force", "--volumes", ident)])


@pytest.mark.parametrize(
    ("cards", "fault"), [(1, "none"), (2, "none"), (2, "reload"), (1, "no_metrics")]
)
async def test_private_scheduler_and_observatory_with_simulated_container(
    cards: int, fault: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = [A, B][:cards]
    parsed = parse_nvidia_smi_csv(
        "\n".join(f"{gpu},{i},example,8000,7000,8.0" for i, gpu in enumerate(ids))
    )
    devices = tuple(replace(d, fake=True) for d in parsed.devices)
    report = kit.Report(tmp_path / "run")
    ident = "a" * 64
    calls = []
    model_samples = iter([50, 2050, 60, 2060])

    def docker(*args: str, **kw: object) -> str:
        calls.append(args[0])
        if args[0] == "create":
            assert "--pull" in args and "never" in args and "none" in args
            return ident
        if args[0] == "container":
            return ident + " " + report.run
        if args[0] == "wait":
            return "137"
        if args[0] == "exec" and "nvidia-smi" in args:
            if "--query-gpu=uuid,memory.used" in args:
                used = next(model_samples)
                return "\n".join(f"{key}, {used}" for key in reversed(ids))
            return "\n".join(reversed(ids))
        if args[0] == "exec" and "-i" in args:
            mode = args[-2]
            if mode == "compute":
                return json.dumps(
                    {"devices": cards, **{f"peak_bytes_{i}": 8388608 for i in range(cards)}}
                )
            values = {key: 1 for key in kit.LIMITS[mode]}
            if mode == "disconnect":
                values["done"] = 0
                if fault == "no_metrics":
                    values["busy_observed"] = 0
                    del values["idle_after_close_ms"]
            if mode == "inference" and fault == "reload" and calls.count("create") == 2:
                values["tokens"] = 0
            if mode == "concurrent":
                values["completed"] = 2
            return json.dumps(values)
        return ""

    monkeypatch.setattr(kit, "docker", docker)
    payload = "".join(f"CUDA:{device}\n{device}, 1001, 2000\n" for device in ids).encode()
    fake_container = SimpleNamespace(
        id=ident,
        labels={kit.LABEL: report.run},
        reload=lambda: None,
        attrs={"State": {"Running": True, "Status": "running", "StartedAt": "fixture"}},
        top=lambda **kw: {"Processes": [["1001", "VLLM::EngineCore"]]},
        exec_run=lambda *a, **kw: (0, payload),
    )
    client = SimpleNamespace(
        containers=SimpleNamespace(get=lambda key: fake_container), close=lambda: None
    )
    monkeypatch.setattr(kit, "DockerClient", lambda **kw: client)
    async with private_trial(IMAGE, devices) as trial:
        if fault == "reload":
            with pytest.raises(ValueError, match="incomplete inference evidence"):
                await kit.run_trial(trial, tmp_path, "test", report)
            assert calls.count("rm") == 2
            assert "reallocated-and-released" not in report.events.read_text(encoding="utf-8")
            return
        await kit.run_trial(trial, tmp_path, "test", report)
    assert calls.count("rm") == 2 and calls.count("kill") == 1
    text = report.events.read_text(encoding="utf-8")
    assert A not in text and B not in text
    rows = [json.loads(line) for line in text.splitlines()]
    assert [r["reserved"] for r in rows if r["stage"] == "observatory"] == [
        0,
        cards,
        cards,
        cards,
        0,
        cards,
        cards,
        0,
    ]
    assert report.disconnect_unknown == (fault == "no_metrics")
    assert ("disconnect-idle-unknown" in text) == report.disconnect_unknown
    for stage in ("ready", "model-residency", "model-memory", "inference"):
        assert [row["cycle"] for row in rows if row["stage"] == stage] == [1, 2]
    assert rows[-1]["stage"] == "reallocated-and-released"


def test_runner_failure_does_not_export_private_values(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import os

    async def fail(model: Path, wanted: list[str], report: kit.Report) -> None:
        assert os.getenv("MINI_DEVICE_METRICS_DIR") != "private-directory"
        raise RuntimeError("secret-error-detail")

    monkeypatch.setattr(kit, "execute", fail)
    monkeypatch.setenv("MINI_DEVICE_METRICS_DIR", "private-directory")
    out = tmp_path / "evidence"
    args = [
        "--execute",
        "--isolated",
        "--device",
        A,
        "--output",
        str(out),
        "--model",
        "private-model",
    ]
    assert kit.main(args) == 1
    assert os.getenv("MINI_DEVICE_METRICS_DIR") == "private-directory"
    assert kit.main(args) == 2
    content = (
        capsys.readouterr().out
        + (out / "samples.jsonl").read_text(encoding="utf-8")
        + (out / "report.md").read_text(encoding="utf-8")
    )
    assert "incomplete" in content and "NOT_VERIFIED" in content
    assert all(
        raw not in content
        for raw in ("secret-error-detail", A, "private-directory", "private-model")
    )


def test_in_container_protocol_via_memory_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    counts = iter([0, 1, 0])

    def serve(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/metrics":
            return httpx.Response(
                200, text=f"vllm:num_requests_running {next(counts)}\nvllm:num_requests_waiting 0"
            )
        if req.url.path == "/health":
            return httpx.Response(200)
        if req.url.path == "/version":
            return httpx.Response(200, json={"version": "fixture"})
        assert req.url.path == "/v1/chat/completions"
        if not json.loads(req.content)["stream"]:
            return httpx.Response(
                200,
                json={
                    "choices": [{"message": {"content": "one"}}],
                    "usage": {"completion_tokens": 1},
                },
            )
        events = [
            {"choices": [{"delta": {"role": "assistant"}}]},
            {"choices": [{"delta": {"content": "one"}}]},
        ]
        stream = "".join("data: " + json.dumps(e) + "\n\n" for e in events) + "data: [DONE]\n\n"
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, text=stream)

    original = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: original(transport=httpx.MockTransport(serve), **kw)
    )
    assert o6_probe.probe("ready", "fixture")["ready_ms"] >= 0
    assert o6_probe.probe("inference", "")["tokens"] == 1
    sse = o6_probe.probe("sse", "")
    assert sse["chunks"] == 1 and sse["done"] == 1
    close = o6_probe.probe("disconnect", "")
    assert close["done"] == 0 and close["busy_observed"] == 1 and close["idle_after_close_ms"] >= 0
    assert o6_probe.probe("concurrent", "")["completed"] == 2


def test_sigterm_path_releases_container_and_restores_handler(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    original = signal.getsignal(signal.SIGTERM)
    calls = []

    async def interrupted(model: Path, wanted: list[str], report: kit.Report) -> None:
        ident = "a" * 64

        def docker(*args: str, **kwargs: object) -> str:
            calls.append(args[0])
            if args[0] == "container":
                return ident + " " + report.run
            return ident

        monkeypatch.setattr(kit, "docker", docker)
        with kit.container(report, IMAGE, wanted, model):
            handler = signal.getsignal(signal.SIGTERM)
            assert callable(handler)
            handler(signal.SIGTERM, None)

    monkeypatch.setattr(kit, "execute", interrupted)
    out = tmp_path / "report"
    assert (
        kit.main(
            ["--execute", "--isolated", "--device", A, "--output", str(out), "--model", "unused"]
        )
        == 1
    )
    assert signal.getsignal(signal.SIGTERM) == original and calls[-1] == "rm"
    assert "incomplete" in (out / "samples.jsonl").read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "fault", ["stale_zero", "missing", "still_busy", "changed_labels", "offline"]
)
def test_disconnect_unverified_metrics_are_unknown(
    monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    samples = 0

    def serve(req: httpx.Request) -> httpx.Response:
        nonlocal samples
        if req.url.path == "/metrics":
            samples += 1
            if fault == "offline":
                return httpx.Response(503)
            if fault == "missing":
                return httpx.Response(200, text="vllm:num_requests_running 0")
            busy = int(
                fault != "stale_zero" and (samples == 2 or (samples > 2 and fault == "still_busy"))
            )
            label = '{model_name="other"}' if fault == "changed_labels" and samples > 2 else ""
            return httpx.Response(
                200,
                text=f"vllm:num_requests_running{label} {busy}\nvllm:num_requests_waiting{label} 0",
            )
        event = {"choices": [{"delta": {"content": "one"}}]}
        return httpx.Response(
            200,
            headers={"Content-Type": "text/event-stream"},
            text="data: " + json.dumps(event) + "\n\n",
        )

    original = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: original(transport=httpx.MockTransport(serve), **kw)
    )
    monkeypatch.setattr(o6_probe.time, "sleep", lambda _: None)
    result = o6_probe.probe("disconnect", "")
    assert result["busy_observed"] == int(fault in {"still_busy", "changed_labels"})
    assert "idle_after_close_ms" not in result


def test_metrics_gap_marks_run_unverified(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def unknown(model: Path, wanted: list[str], report: kit.Report) -> None:
        report.disconnect_unknown = True

    monkeypatch.setattr(kit, "execute", unknown)
    out = tmp_path / "report"
    assert (
        kit.main(
            ["--execute", "--isolated", "--device", A, "--model", "unused", "--output", str(out)]
        )
        == 1
    )
    last = json.loads((out / "samples.jsonl").read_text(encoding="utf-8").splitlines()[-1])
    assert last["disconnect_unknown"] and last["hardware"] == "NOT_VERIFIED"
